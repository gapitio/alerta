import json
import logging
import smtplib
from datetime import UTC, datetime, timedelta
from threading import Thread

import requests
from cryptography.fernet import Fernet, InvalidToken
from flask import current_app

from alerta.models.alert import Alert
from alerta.models.notification_delay import NotificationDelay
from alerta.models.notification_history import NotificationHistory
from alerta.models.notification_rule import (NotificationChannel,
                                             NotificationRule)
from alerta.models.on_call import OnCall
from alerta.models.user import NotificationInfo
from alerta.plugins import PluginBase

LOG = logging.getLogger('alerta.plugins.notification_rule')
TWILIO_MAX_SMS_LENGTH = 1600
TWILIO_BASE_URL = 'https://api.twilio.com/2010-04-01/Accounts'

LINK_MOBILITY_XML = """
<?xml version="1.0" encoding="UTF-8"?>
<SESSION>
  <CLIENT>%(username)s</CLIENT>
  <PW>%(password)s</PW>
  <MSGLST>
    <MSG>
      <TEXT>%(message)s</TEXT>
      <SND>%(sender)s</SND>
      <RCV>{receivers}</RCV>
    </MSG>
  </MSGLST>
</SESSION>
""".split('\n')


def remove_unspeakable_chr(message: str, unspeakables: 'dict[str,str]|None' = None):
    """
    Removes unspeakable characters from string like _,-,:.
    unspeakables: dictionary with keys as unspeakable charecters and value as replace string
    """
    unspeakable_chrs = {'_': ' ', ' - ': '. ', ' -': '.', '-': ' ', ':': '.'}
    unspeakable_chrs.update(unspeakables or {})
    speakable_message = message
    for unspeakable_chr, replacement_str in unspeakable_chrs.items():
        speakable_message = speakable_message.replace(unspeakable_chr, replacement_str)
    return speakable_message


def make_call(message: str, channel: NotificationChannel, receiver: str, fernet: Fernet, **kwargs):
    twiml_message = f'<Response><Pause/><Say>{remove_unspeakable_chr(message)}</Say></Response>'
    data = {'Twiml': twiml_message, 'From': channel.sender, 'To': receiver}
    api_sid = fernet.decrypt(channel.api_sid.encode()).decode()
    account_sid = channel.platform_id or api_sid
    api_token = fernet.decrypt(channel.api_token.encode()).decode()
    send_sms(message, channel, receiver, fernet)
    return requests.post(f'{TWILIO_BASE_URL}/{account_sid}/Calls.json', data=data, headers={'Content-Encoding': 'application/json'}, auth=(api_sid, api_token), timeout=(2, 10))


def send_sms(message: str, channel: NotificationChannel, receiver: str, fernet: Fernet, **kwargs):
    restricted_message = message[: TWILIO_MAX_SMS_LENGTH - 4]
    body = message if len(message) <= TWILIO_MAX_SMS_LENGTH else restricted_message[: restricted_message.rfind(' ')] + ' ...'
    data = {'Body': body, 'From': channel.sender, 'To': receiver}
    api_sid = fernet.decrypt(channel.api_sid.encode()).decode()
    account_sid = channel.platform_id or api_sid
    api_token = fernet.decrypt(channel.api_token.encode()).decode()
    return requests.post(f'{TWILIO_BASE_URL}/{account_sid}/Messages.json', data=data, headers={'Content-Encoding': 'application/json'}, auth=(api_sid, api_token), timeout=(2, 10))


def check_keys(obj, *keys: str):
    return isinstance(obj, dict) and len([key for key in keys if key in obj]) == len(keys)


def send_sms_eagle(message: str, channel: NotificationChannel, receivers: 'list[str]', fernet: Fernet, **kwargs):
    host = f"{channel.host}/api/v2/messages/sms"
    headers = {
        'access-token': fernet.decrypt(channel.api_token.encode()).decode(),
        'Content-Type': 'application/json'
    }
    data = {
        'to': list(receivers),
        'text': message,
    }
    return requests.post(host, json=data, headers=headers, verify=channel.verify if channel.verify is None or channel.verify.lower() != 'false' else False, timeout=(2, 10))


def update_bearer(channel: NotificationChannel, fernet):
    if channel.type == 'my_link':
        now = datetime.now()
        if channel.bearer is None or channel.bearer_timeout < (now + timedelta(0, 600)):
            response = mylink_bearer_request(channel, fernet)
            if response is None:
                return channel
            elif response.status_code == 200:
                try:
                    data = response.json()
                    bearer = data['access_token']
                    timeout = now + timedelta(0, data['expires_in'])
                except (ValueError, KeyError):
                    LOG.error(f'NotificationChannel({channel.id}): Failed to update access token for myLink channel. Unable to decode response: {response.status_code} {response.content}')
                else:
                    channel = channel.update_bearer(bearer, timeout)
                    LOG.info(f'NotificationChannel({channel.id}): Updated access_token for myLink channel')
            else:
                LOG.error(f'NotificationChannel({channel.id}): Failed to update access token for myLink channel with response: {response.status_code} {response.content}')
    return channel


def mylink_bearer_request(channel: NotificationChannel, fernet: Fernet):
    try:
        data = {
            'client_id': fernet.decrypt(channel.api_sid.encode()).decode(),
            'client_secret': fernet.decrypt(channel.api_token.encode()).decode(),
            'grant_type': 'client_credentials'
        }
        headers = {'Content-Type': 'application/x-www-form-urlencoded'}
        return requests.post('https://sso.linkmobility.com/auth/realms/CPaaS/protocol/openid-connect/token', headers=headers, data=data, timeout=(2, 10))
    except InvalidToken:
        LOG.error('NotificationChannel(%s): %s', channel.id, INVALID_TOKEN_MESSAGES[1])
        return
    except requests.RequestException as e:
        LOG.error('NotificationChannel(%s): Failed to update bearer for channel due to %s', channel.id, e)
        return


def send_mylink_sms(message: str, channel: NotificationChannel, receivers: 'list[str]', fernet: Fernet, **kwargs):
    bearer = channel.bearer
    data = json.dumps([{'recipient': receiver, 'content': {'text': message, 'options': {'sms.sender': channel.sender}}} for receiver in receivers])
    headers = {'Content-Type': 'application/json', 'Authorization': f'Bearer {bearer}'}
    return requests.post('https://api.linkmobility.com/sms/v1', data=data, headers=headers, timeout=(2, 10))


def send_link_mobility_xml(message: str, channel: NotificationChannel, receivers: 'list[str]', fernet: Fernet, **kwargs):
    content = {'message': message, 'username': fernet.decrypt(channel.api_sid.encode()).decode(), 'sender': channel.sender, 'password': fernet.decrypt(channel.api_token.encode()).decode()}

    xml_content: 'list[str]' = kwargs['xml']
    for line in xml_content:
        receive_start = line.find('{receivers}')
        if receive_start == -1:
            continue
        _receiver_lines = [line.replace('{receivers}', receiver.replace('+', '')) for receiver in receivers]
        xml_content[xml_content.index(line)] = ''.join(_receiver_lines)
    xml_string = ''.join(xml_content)

    data = xml_string.replace('{', '%(').replace('}', ')s') % content

    headers = {'Content-Type': 'application/xml; charset=UTF-8'}
    return requests.post(f'{channel.host}', data.encode('utf-8'), headers=headers, verify=channel.verify if channel.verify is None or channel.verify.lower() != 'false' else False, timeout=(2, 10))


def send_smtp_mail(message: str, channel: NotificationChannel, receivers: set, fernet: Fernet, subject: str, **kwargs):
    server = smtplib.SMTP_SSL(channel.host, timeout=10)
    api_sid = fernet.decrypt(channel.api_sid.encode()).decode()
    api_token = fernet.decrypt(channel.api_token.encode()).decode()
    server.login(api_sid, api_token)
    server.sendmail(channel.sender, list(receivers), f"From: {channel.sender}\nTo: {','.join(receivers)}\nSubject: {subject}\n\n{message}")
    server.quit()


def send_email(message: str, channel: NotificationChannel, receivers: set, fernet: Fernet, subject: str, **kwargs):
    data = {
        'personalizations': [
            {'to': [{'email': email} for email in receivers]}
        ],
        'from': {'email': channel.sender},
        'subject': subject,
        'content': [{'type': 'text/html', 'value': message.replace('\n', '<br>')}],
    }
    api_token = fernet.decrypt(channel.api_token.encode()).decode()
    headers = {
        'Content-Type': 'application/json',
        'Authorization': f'Bearer {api_token}',
    }
    return requests.post('https://api.sendgrid.com/v3/mail/send', json=data, headers=headers, timeout=(2, 10))


def get_message_obj(alertobj: 'dict') -> 'dict':
    alertobjcopy = alertobj.copy()
    for objname, objval in alertobj.items():
        try:
            value_type = type(objval)
            if objname != 'history' and objname != 'twilioRules' and objname != 'notificationRules' and objname != 'onCalls' and value_type == list:
                alertobjcopy[objname] = ', '.join(objval)
            if value_type == str and objname == 'severity':
                alertobjcopy[objname] = objval.capitalize()
            if value_type == dict:
                for cmpxobjname, cmpxobjval in objval.items():
                    alertobjcopy[f'{objname}.{cmpxobjname}'] = cmpxobjval
            if value_type == list:
                for index, value in enumerate(objval):
                    alertobjcopy[f'{objname}[{index}]'] = value
        except Exception as err:
            LOG.error('NotificationRulePlugin, Alert(%s): Unable to make message object of {%s: %s} due to: %s', alertobj.get('id'), objname, objval, str(err))
            continue
    return alertobjcopy


def log_notification(sent: bool, message: str, channel: NotificationChannel, rule: str, alert: str, receivers: 'list[str]', error: 'tuple[str, str | None] | None | str' = None, id: str = None):
    error_msg, log_msg, *_ = (error, None) if isinstance(error, str) else (None, None) if error is None else error
    NotificationHistory.parse({
        'id': id,
        'sent': sent,
        'message': message,
        'channel': channel.id,
        'rule': rule,
        'alert': alert,
        'sender': channel.sender,
        'receiver': ','.join(receivers),
        'error': error_msg
    }).create()
    if log_msg:
        (LOG.debug if sent else LOG.error)('NotificationChannel(%s), NotificationRule(%s): %s', channel.id, rule, log_msg)


def make_status_code_messages(response: requests.Response, channel_type: str, info: str = None, include_content: bool = False):
    return (
        f'Failed to send notification with response code {response.status_code}{": " + response.content.decode() if include_content else ""}{". " + info if info else ""}',
        f'Failed to send {channel_type} notification with response code {response.status_code}: {response.content}'
    )


INVALID_TOKEN_MESSAGES = (
    'Failed to decrypt authentication keys',
    'Failed to decrypt authentication keys. Hint: check that NOTIFICATION_KEY environment variable is set and unchanged since the channel was made'
)


def delay_notification(alert: Alert, notification_rule: NotificationRule):
    delay_time = datetime.now(UTC) + notification_rule.delay_time
    NotificationDelay.parse({
        'alert_id': alert.id,
        'notification_rule_id': notification_rule.id,
        'delay_time': delay_time
    }).create()


def handle_channel(message: str, channel: NotificationChannel, notification_rule: NotificationRule, users: 'set[NotificationInfo]', fernet: Fernet, alert: str, subject: str):
    notification_type = channel.type
    phone_numbers = {*notification_rule.receivers, *[f'{user.country_code}{user.phone_number}' for user in users if user.phone_number is not None]}
    mails = {*[receiver.lower() for receiver in notification_rule.receivers], *[user.email.lower() for user in users if user.email is not None]}

    if notification_type == 'sendgrid':
        if len(mails) == 0:
            return
        try:
            response = send_email(message, channel, mails, fernet, subject)
            if response.status_code != 202:
                try:
                    data = response.json()['errors'][0]
                    log_notification(
                        False, message, channel, notification_rule.id, alert, mails,
                        error=make_status_code_messages(response, channel.type, f'message: {data["message"]}' if check_keys(data, 'message') else None)
                    )

                except (ValueError, KeyError, IndexError, TypeError):
                    log_notification(False, message, channel, notification_rule.id, alert, mails,
                                     error=make_status_code_messages(response, channel.type)
                                     )
            else:
                log_notification(True, message, channel, notification_rule.id, alert, mails)
        except InvalidToken:
            log_notification(False, message, channel, notification_rule.id, alert, mails,
                             error=INVALID_TOKEN_MESSAGES
                             )
        except requests.exceptions.ReadTimeout as e:
            log_notification(False, message, channel, notification_rule.id, alert, mails,
                             error=('Unable to confirm response from sendgrid',
                                    f"Response from sendgrid timed out. Unable to confirm whether messages has been received by sendgrid. {e}")
                             )
        except requests.exceptions.RequestException as e:
            log_notification(False, message, channel, notification_rule.id, alert, mails,
                             error=('Unable to connect to host',
                                    f"Failed to send mail. {e}")
                             )

    elif notification_type == 'smtp':
        if len(mails) == 0:
            return
        try:
            send_smtp_mail(message, channel, mails, fernet, subject)
            log_notification(True, message, channel, notification_rule.id, alert, mails)
        except InvalidToken:
            log_notification(False, message, channel, notification_rule.id, alert, mails,
                             error=INVALID_TOKEN_MESSAGES
                             )
        except Exception as err:
            log_notification(False, message, channel, notification_rule.id, alert, mails,
                             error=('Failed to send mail',
                                    str(err))
                             )
    elif 'twilio' in notification_type:
        for number in phone_numbers:
            if number is None or number == '':
                continue
            try:
                if 'call' in notification_type:
                    response = make_call(message, channel, number, fernet)
                elif 'sms' in notification_type:
                    response = send_sms(message, channel, number, fernet)
                try:
                    response_data = response.json()
                    if not isinstance(response_data, dict):
                        log_notification(False, message, channel, notification_rule.id, alert, [number],
                                         error=('Unable to decode response from twilio',
                                         f"Failed to decode the response from twilio: {response.content}")
                                         )
                        continue
                except ValueError:
                    log_notification(False, message, channel, notification_rule.id, alert, [number],
                                     error=('Unable to decode response from twilio',
                                     f"Failed to decode the response from twilio: {response.content}")
                                     )
                    continue
                if response.status_code != 201:
                    if check_keys(response_data, 'message', 'code'):
                        log_notification(False, message, channel, notification_rule.id, alert, [number],
                                         error=make_status_code_messages(response, channel.type, f'Twilio error: {response_data['code']}: {response_data['message']}. More info: {response_data.get('more_info')}')
                                         )
                    else:
                        log_notification(False, message, channel, notification_rule.id, alert, [number],
                                         error=make_status_code_messages(response, channel.type)
                                         )
                else:
                    log_notification(True, message, channel, notification_rule.id, alert, [number], id=response_data.get('sid'))

            except InvalidToken:
                log_notification(False, message, channel, notification_rule.id, alert, [number],
                                 error=INVALID_TOKEN_MESSAGES
                                 )
            except requests.exceptions.ReadTimeout as e:
                log_notification(False, message, channel, notification_rule.id, alert, [number],
                                 error=('Unable to confirm response from twilio',
                                 f"Response from twilio timed out. Unable to confirm whether messages has been received by twilio. {e}")
                                 )
            except requests.exceptions.RequestException as e:
                log_notification(False, message, channel, notification_rule.id, alert, [number],
                                 error=('Unable to connect to twilio',
                                 f"Failed to send sms. {e}")
                                 )

    elif notification_type == 'link_mobility_xml':
        if len(phone_numbers) == 0:
            return
        try:
            response = send_link_mobility_xml(message, channel, phone_numbers, fernet, xml=LINK_MOBILITY_XML.copy())
            if response.content.decode().find('FAIL') != -1:
                log_notification(False, message, channel, notification_rule.id, alert, phone_numbers,
                                 error=(response.content.decode(),
                                        response.content)
                                 )
            else:
                LOG.info(response.content)
                log_notification(True, message, channel, notification_rule.id, alert, phone_numbers)
        except InvalidToken:
            log_notification(False, message, channel, notification_rule.id, alert, phone_numbers,
                             error=INVALID_TOKEN_MESSAGES
                             )
        except requests.exceptions.ReadTimeout as e:
            log_notification(False, message, channel, notification_rule.id, alert, phone_numbers,
                             error=('Unable to confirm response from "link mobility"',
                                    f"Response from device timed out. Unable to confirm whether messages has been received by device. {e}")
                             )
        except requests.exceptions.RequestException as e:
            log_notification(False, message, channel, notification_rule.id, alert, phone_numbers,
                             error=('Failed to send sms',
                                    f"Failed to send sms. {e}")
                             )

    elif notification_type == 'my_link':
        if len(phone_numbers) == 0:
            return
        try:
            response = send_mylink_sms(message, channel, phone_numbers, fernet)
            if response.status_code != 202:
                log_notification(False, message, channel, notification_rule.id, alert, phone_numbers,
                                 error=make_status_code_messages(response, channel.type)
                                 )
            else:
                LOG.info(f'Successfully Sent message to myLink with response: {response.content}')
                try:
                    response_data = response.json()
                    if check_keys(response_data, 'messages'):
                        phone_numbers_confirmed = set()
                        for msg in response_data['messages']:
                            if check_keys(msg, 'recipient'):
                                phone_numbers_confirmed.add(msg['recipient'])
                                log_notification(True, message, channel, notification_rule.id, alert, [msg['recipient']], id=msg.get('messageId'))
                            else:
                                LOG.error('NotificationChannel(%s), NotificationRule(%s): Failed to find recipient in message obj: %s', channel.id, notification_rule.id, msg)
                                continue
                        if len(phone_numbers) != len(phone_numbers_confirmed):
                            log_notification(False, message, channel, notification_rule.id, alert, [number for number in phone_numbers if number not in phone_numbers_confirmed],
                                             error='Failed to confirm whether message was sent'
                                             )
                    else:
                        log_notification(False, message, channel, notification_rule.id, alert, phone_numbers,
                                         error=('Failed to confirm whether messages were sent',
                                                f"Failed to confirm messages sent. Response from server: {response.content}")
                                         )
                except (ValueError, KeyError, TypeError) as e:
                    log_notification(False, message, channel, notification_rule.id, alert, phone_numbers,
                                     error=('Unable to decode response from "my link"',
                                            f"Failed to decode response from my link. Unable to confirm whether messages has been received by the server. {e}")
                                     )

        except requests.exceptions.ReadTimeout as e:
            log_notification(False, message, channel, notification_rule.id, alert, phone_numbers,
                             error=('Unable to confirm response from "my link"',
                                    f"Response from my link server timed out. Unable to confirm whether messages has been received by the server. {e}")
                             )
        except requests.exceptions.RequestException as e:
            log_notification(False, message, channel, notification_rule.id, alert, phone_numbers,
                             error=('Unable to connect to host',
                                    f"Failed to send sms. {e}")
                             )

    elif notification_type == 'sms_eagle':
        if len(phone_numbers) == 0:
            return
        try:
            response = send_sms_eagle(message, channel, phone_numbers, fernet)
            if response.status_code != 200:
                log_notification(False, message, channel, notification_rule.id, alert, phone_numbers,
                                 error=make_status_code_messages(response, channel.type, include_content=True)
                                 )
            else:
                LOG.info(f'Successfully Sent message to SMSeagle with response: {response.content}')
                try:
                    results = response.json()
                except ValueError:
                    results = None
                if not isinstance(results, list):
                    log_notification(False, message, channel, notification_rule.id, alert, phone_numbers,
                                     error=('Unexpected response from SMSeagle device',
                                            f'Unexpected response from SMSeagle: {response.content}')
                                     )
                    return
                for number_info in results:
                    info = number_info if isinstance(number_info, dict) else {}
                    number = str(info.get('number', 'unknown'))
                    eagle_id = f'{channel.id} {info["id"]}' if 'id' in info else None
                    res_message = info.get('message')
                    if res_message == 'OK':
                        log_notification(True, message, channel, notification_rule.id, alert, [number], id=eagle_id)
                    else:
                        log_notification(False, message, channel, notification_rule.id, alert, [number], id=eagle_id,
                                         error=(str(res_message or f'Unexpected entry: {number_info}'),
                                         'Unable to confirm message from sms-eagle')
                                         )
        except InvalidToken:
            log_notification(False, message, channel, notification_rule.id, alert, phone_numbers,
                             error=INVALID_TOKEN_MESSAGES
                             )
        except requests.exceptions.ReadTimeout as e:
            log_notification(False, message, channel, notification_rule.id, alert, phone_numbers,
                             error=('Unable to confirm response from eagle device',
                                    f"Response from device timed out. Unable to confirm whether messages has been received by device. {e}")
                             )
        except requests.exceptions.RequestException as e:
            log_notification(False, message, channel, notification_rule.id, alert, phone_numbers,
                             error=('Unable to connect to host',
                                    f"Failed to send sms. {e}")
                             )


def handle_test(channel: NotificationChannel, info: NotificationRule, config):
    message = info.text if info.text != '' else 'this is a test message for testing a notification_channel in alerta'
    subject = info.subject if info.subject != '' and info.subject is not None else 'Alerta Test Notification'
    fernet = Fernet(config['NOTIFICATION_KEY'])
    channel = update_bearer(channel, fernet)
    handle_channel(message, channel, info, info.users, fernet, 'Test Notification Channel', subject)


def get_notification_trigger_text(rule: NotificationRule, alert: Alert, status: str):
    for trigger in rule.triggers:
        from_check = trigger.from_severity == [] or alert.previous_severity in trigger.from_severity
        to_check = trigger.to_severity == [] or alert.severity in trigger.to_severity
        if (from_check and to_check) and ((status == '' or status in trigger.status) and (status != '' or trigger.status == [] or alert.status in trigger.status)):
            return trigger.text.replace('%(default)s', rule.text) if trigger.text != '' and trigger.text is not None else rule.text


def handle_notifications(alert: 'Alert', notifications: 'list[tuple[NotificationRule,NotificationChannel, list[set[NotificationInfo | None]]]]', on_users: 'list[set[NotificationInfo | None]]', fernet: Fernet, app_context, status: str = ''):
    app_context.push()
    standard_message = '%(environment)s: %(severity)s alert for %(service)s - %(resource)s is %(event)s'
    default_subject = 'Alerta Notification'
    for notification_rule, channel, users in notifications:
        if channel is None:
            continue

        if notification_rule.use_oncall:
            users.update(on_users)
        msg_obj = get_message_obj({**alert.serialize, 'status': status} if status != '' else alert.serialize)
        text = get_notification_trigger_text(notification_rule, alert, status)
        message = (
            text if text != '' and text is not None else standard_message
        ) % msg_obj
        subject = (notification_rule.subject if notification_rule.subject != '' and notification_rule.subject is not None else default_subject) % msg_obj
        try:
            handle_channel(message, channel, notification_rule, users, fernet, alert.id, subject)
        except Exception as e:
            log_notification(False, message, channel, notification_rule.id, alert.id, ['Unknown'], error='Failed to send notification')
            LOG.exception('NotificationChannel(%s), NotificationRule(%s): Unhandled error for notification channel type %s: %s', channel.id, notification_rule.id, channel.type, e)


def handle_alert(alert: Alert, config, stat: str = ''):
    notification_rules = NotificationRule.find_all_active(alert) if stat == '' else NotificationRule.find_all_active_status(alert, stat)
    if len(notification_rules) == 0:
        return
    fernet = Fernet(config['NOTIFICATION_KEY'])
    notifications = []
    for rule in notification_rules:
        if rule.delay_time is not None:
            delay_notification(alert, rule)
        else:
            notifications.append([rule, update_bearer(rule.channel, fernet), rule.users])
    on_users = set()
    for on_call in OnCall.find_all_active(alert):
        on_users.update(on_call.users)
    Thread(target=handle_notifications, args=[alert, notifications, on_users, fernet, current_app.app_context(), stat]).start()


def handle_delay(delay: NotificationDelay):
    fernet = Fernet(current_app.config['NOTIFICATION_KEY'])
    alert = Alert.find_by_id(delay.alert_id)
    rule = NotificationRule.find_by_id(delay.notification_rule_id)
    channel = update_bearer(rule.channel, fernet)
    on_users = [on_call.users for on_call in OnCall.find_all_active(alert)]
    Thread(target=handle_notifications, args=[alert, [(rule, channel, rule.users)], on_users, fernet, current_app.app_context()]).start()


class NotificationRulesHandler(PluginBase):
    """
    Default notification rules handler for sending messages and making calls
    when a notification rule is active during new alert status
    """

    def pre_receive(self, alert, **kwargs):
        return alert

    def post_receive(self, alert: 'Alert', **kwargs):
        if not alert or alert.is_shelved:
            return
        NotificationDelay.delete_alert(alert.id)
        config = kwargs.get('config')
        if alert.duplicate_count != 0:
            return
        handle_alert(alert, config)

    def status_change(self, alert, status, text, **kwargs):
        if not alert:
            return
        NotificationDelay.delete_alert(alert.id)
        stat = status if isinstance(status, str) else status.value
        config = kwargs.get('config')
        handle_alert(alert, config, stat)

    def take_action(self, alert, action, text, **kwargs):
        raise NotImplementedError

    def delete(self, alert, **kwargs) -> bool:
        raise NotImplementedError
