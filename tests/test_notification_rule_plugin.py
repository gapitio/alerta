import json
import os
import unittest
from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock, patch

import requests

from alerta.app import create_app, db, plugins
from alerta.models.key import ApiKey


def get_id(object: dict):
    return object['id']


def get_delay_id(object: dict):
    return {'rule_id': object['notification_rule_id'], 'alert_id': object['alert_id']}


def get_history_id(object: dict):
    return {'rule_id': object['rule'], 'alert_id': object['alert']}


class ChannelNotificationTestCase(unittest.TestCase):
    def setUp(self) -> None:
        test_config = {
            'TESTING': True,
            'AUTH_REQUIRED': True,
            'CUSTOMER_VIEWS': True,
            'PLUGINS': ['notification_rule'],
        }
        self.app = create_app(test_config)
        self.client = self.app.test_client()

        self.sms_channel = {
            'id': 'SMS_Channel',
            'sender': 'sender',
            'type': 'twilio_sms',
            'apiToken': 'api_token',
            'apiSid': 'api_sid',
        }

        self.prod_alert = {
            'resource': 'node404',
            'event': 'node_down',
            'environment': 'Production',
            'severity': 'minor',
            'correlate': ['node_down', 'node_marginal', 'node_up'],
            'service': ['Core', 'Web', 'Network'],
            'group': 'Network',
            'tags': ['level=20', 'switch:off'],
        }

        with self.app.test_request_context('/'):
            self.app.preprocess_request()
            self.admin_api_key = ApiKey(
                user='admin@alerta.io',
                scopes=['admin', 'read', 'write'],
                text='demo-key',
            )
            self.admin_api_key.create()

        self.headers = {
            'Authorization': f'Key {self.admin_api_key.key}',
            'Content-type': 'application/json',
        }

    def tearDown(self) -> None:
        plugins.plugins.clear()
        db.destroy()

    def get_api_obj(self, apiurl: str, apiheaders: dict, status_code: int = 200) -> dict:
        response = self.client.get(apiurl, headers=apiheaders)
        self.assertEqual(response.status_code, status_code)
        return json.loads(response.data.decode('utf-8'))

    def create_api_obj(self, apiurl: str, apidata: dict, apiheaders: dict, status_code: int = 201) -> dict:
        response = self.client.post(apiurl, data=json.dumps(apidata), headers=apiheaders)
        self.assertEqual(response.status_code, status_code)
        return json.loads(response.data.decode('utf-8'))

    def test_delayed_notifications(self):
        notification_rule = {
            'environment': 'Production',
            'channelId': 'SMS_Channel',
            'service': ['Core'],
            'receivers': [],
        }

        delayed_notification_rule = {
            'environment': 'Production',
            'channelId': 'SMS_Channel',
            'service': ['Core'],
            'receivers': [],
            'delayTime': '1 second'
        }

        self.channel_id = self.create_api_obj('/notificationchannels', self.sms_channel, self.headers)['id']
        data = self.create_api_obj('/notificationrules', notification_rule, self.headers)
        notification_rule_id = data['id']

        delayed_notification_rule = self.create_api_obj('/notificationrules', delayed_notification_rule, self.headers)
        delayed_notification_rule_id = delayed_notification_rule['id']
        self.assertEqual(delayed_notification_rule['notificationRule']['delayTime'], 1)

        # new alert should activate notification_rule
        start = datetime.now(UTC)
        data = self.create_api_obj('/alert', self.prod_alert, self.headers)
        alert_id = data['id']
        active_notification_rules = self.create_api_obj('/notificationrules/active', data['alert'], self.headers, 200)['notificationRules']
        self.assertIn(
            notification_rule_id,
            map(get_id, active_notification_rules),
        )
        delayed_rules = self.get_api_obj('/notificationdelay', self.headers)['notificationDelays']
        self.assertNotEqual(delayed_rules, [])
        self.assertIn({'rule_id': delayed_notification_rule_id, 'alert_id': alert_id}, map(get_delay_id, delayed_rules))
        delayed_data = self.get_api_obj('/notificationdelay/fire', self.headers)
        self.assertEqual(delayed_data['notifications'], [])
        deadline = datetime.now(UTC) + timedelta(seconds=5)
        while len(delayed_data['notifications']) == 0:
            self.assertLess(datetime.now(UTC), deadline, 'Delayed notification did not fire within 5 seconds')
            delayed_data = self.get_api_obj('/notificationdelay/fire', self.headers)

        self.assertGreaterEqual(datetime.now(UTC) - start, timedelta(seconds=1))
        self.assertIn({'rule_id': delayed_notification_rule_id, 'alert_id': alert_id}, map(get_delay_id, delayed_data['notifications']))

    def test_twilio_sms_channel(self):
        try:
            twilio_config = {
                'token': os.environ['TWILIO_TOKEN'],
                'sid': os.environ['TWILIO_SID'],
                'sender': os.environ['TWILIO_SENDER'],
                'receiver': os.environ['TWILIO_RECEIVER']
            }
        except KeyError:
            self.skipTest('Missing required twilio environment')
        notification_rule = {
            'environment': 'Production',
            'channelId': 'sms',
            'service': ['Core'],
            'receivers': [twilio_config['receiver']],
        }

        channel = {
            'id': 'sms',
            'sender': twilio_config['sender'],
            'type': 'twilio_sms',
            'apiToken': twilio_config['token'],
            'apiSid': twilio_config['sid']
        }

        self.create_api_obj('/notificationchannels', channel, self.headers)
        data = self.create_api_obj('/notificationrules', notification_rule, self.headers)
        notification_rule_id = data['id']

        data = self.create_api_obj('/alert', self.prod_alert, self.headers)
        alert_id = data['id']
        active_notification_rules = self.create_api_obj('/notificationrules/active', data['alert'], self.headers, 200)['notificationRules']
        self.assertIn(
            notification_rule_id,
            map(get_id, active_notification_rules),
        )
        history = self.get_api_obj('notificationhistory', self.headers)['notificationHistory']

        while len(history) == 0:
            history = self.get_api_obj('notificationhistory', self.headers)['notificationHistory']

        self.assertIn(
            {'rule_id': notification_rule_id, 'alert_id': alert_id},
            map(get_history_id, history)
        )
        self.assertTrue(history[0]['sent'])

    def test_sendgrid_channel(self):
        try:
            sendgrid_config = {
                'token': os.environ['SENDGRID_TOKEN'],
                'sender': os.environ['SENDGRID_SENDER'],
                'receiver': os.environ['SENDGRID_RECEIVER']
            }
        except KeyError:
            self.skipTest('Missing required twilio environment')
        notification_rule = {
            'environment': 'Production',
            'channelId': 'sms',
            'service': ['Core'],
            'receivers': [sendgrid_config['receiver']],
        }

        channel = {
            'id': 'sms',
            'sender': sendgrid_config['sender'],
            'type': 'sendgrid',
            'apiToken': sendgrid_config['token'],
        }

        self.create_api_obj('/notificationchannels', channel, self.headers)
        data = self.create_api_obj('/notificationrules', notification_rule, self.headers)
        notification_rule_id = data['id']

        data = self.create_api_obj('/alert', self.prod_alert, self.headers)
        alert_id = data['id']
        active_notification_rules = self.create_api_obj('/notificationrules/active', data['alert'], self.headers, 200)['notificationRules']
        self.assertIn(
            notification_rule_id,
            map(get_id, active_notification_rules),
        )
        history = self.get_api_obj('notificationhistory', self.headers)['notificationHistory']

        while len(history) == 0:
            history = self.get_api_obj('notificationhistory', self.headers)['notificationHistory']

        self.assertIn(
            {'rule_id': notification_rule_id, 'alert_id': alert_id},
            map(get_history_id, history)
        )
        self.assertTrue(history[0]['sent'])

    def create_sms_eagle_rule(self, receivers: 'list[str]') -> str:
        channel = {
            'id': 'sms_eagle',
            'sender': 'sender',
            'type': 'sms_eagle',
            'apiToken': 'eagle_token',
            'host': 'https://smseagle.example.com',
            'verify': 'false',
        }
        notification_rule = {
            'environment': 'Production',
            'channelId': 'sms_eagle',
            'service': ['Core'],
            'receivers': receivers,
        }
        self.create_api_obj('/notificationchannels', channel, self.headers)
        return self.create_api_obj('/notificationrules', notification_rule, self.headers)['id']

    def wait_for_history(self, count: int) -> 'list[dict]':
        deadline = datetime.now(UTC) + timedelta(seconds=5)
        history = self.get_api_obj('/notificationhistory', self.headers)['notificationHistory']
        while len(history) < count:
            self.assertLess(datetime.now(UTC), deadline, f'Expected {count} notification history entries within 5 seconds, got {len(history)}')
            history = self.get_api_obj('/notificationhistory', self.headers)['notificationHistory']
        return history

    @patch('alerta.plugins.notification_rule.requests.post')
    def test_sms_eagle_channel(self, mock_post):
        mock_post.return_value = MagicMock(
            status_code=200,
            content=b'[]',
            json=lambda: [
                {'message': 'OK', 'number': '4711111111', 'id': 101},
                {'message': 'Invalid number', 'number': '4722222222', 'id': 102},
            ],
        )
        notification_rule_id = self.create_sms_eagle_rule(['4711111111', '4722222222'])

        alert_id = self.create_api_obj('/alert', self.prod_alert, self.headers)['id']
        history = self.wait_for_history(2)

        mock_post.assert_called_once()
        args, kwargs = mock_post.call_args
        self.assertEqual(args[0], 'https://smseagle.example.com/api/v2/messages/sms')
        self.assertEqual(kwargs['headers']['access-token'], 'eagle_token')
        self.assertCountEqual(kwargs['json']['to'], ['4711111111', '4722222222'])
        self.assertIn('node404', kwargs['json']['text'])
        self.assertFalse(kwargs['verify'])

        for entry in history:
            self.assertEqual(entry['rule'], notification_rule_id)
            self.assertEqual(entry['alert'], alert_id)
        by_receiver = {entry['receiver']: entry for entry in history}
        self.assertTrue(by_receiver['4711111111']['sent'])
        self.assertEqual(by_receiver['4711111111']['id'], 'sms_eagle 101')
        self.assertFalse(by_receiver['4722222222']['sent'])
        self.assertEqual(by_receiver['4722222222']['id'], 'sms_eagle 102')
        self.assertEqual(by_receiver['4722222222']['error'], 'Invalid number')

    @patch('alerta.plugins.notification_rule.requests.post')
    def test_sms_eagle_channel_error_response(self, mock_post):
        mock_post.return_value = MagicMock(status_code=401, content=b'{"error": "Unauthorized"}')
        notification_rule_id = self.create_sms_eagle_rule(['4711111111'])

        alert_id = self.create_api_obj('/alert', self.prod_alert, self.headers)['id']
        history = self.wait_for_history(1)

        self.assertEqual(len(history), 1)
        self.assertEqual(history[0]['rule'], notification_rule_id)
        self.assertEqual(history[0]['alert'], alert_id)
        self.assertFalse(history[0]['sent'])
        self.assertEqual(history[0]['receiver'], '4711111111')
        self.assertEqual(history[0]['error'], 'Failed to send notification with response code 401: {"error": "Unauthorized"}')

    @patch('alerta.plugins.notification_rule.requests.post')
    def test_sms_eagle_channel_connect_timeout(self, mock_post):
        mock_post.side_effect = requests.exceptions.ConnectTimeout('timed out')
        notification_rule_id = self.create_sms_eagle_rule(['4711111111'])

        alert_id = self.create_api_obj('/alert', self.prod_alert, self.headers)['id']
        history = self.wait_for_history(1)

        self.assertEqual(len(history), 1)
        self.assertEqual(history[0]['rule'], notification_rule_id)
        self.assertEqual(history[0]['alert'], alert_id)
        self.assertFalse(history[0]['sent'])
        self.assertEqual(history[0]['error'], 'Unable to connect to host')

    @patch('alerta.plugins.notification_rule.requests.post')
    def test_sms_eagle_channel_read_timeout(self, mock_post):
        mock_post.side_effect = requests.exceptions.ReadTimeout('read timed out')
        self.create_sms_eagle_rule(['4711111111'])

        self.create_api_obj('/alert', self.prod_alert, self.headers)
        history = self.wait_for_history(1)

        self.assertEqual(len(history), 1)
        self.assertFalse(history[0]['sent'])
        self.assertEqual(history[0]['error'], 'Unable to confirm response from eagle device')

    @patch('alerta.plugins.notification_rule.requests.post')
    def test_sms_eagle_channel_invalid_host(self, mock_post):
        mock_post.side_effect = requests.exceptions.MissingSchema('No scheme supplied')
        self.create_sms_eagle_rule(['4711111111'])

        self.create_api_obj('/alert', self.prod_alert, self.headers)
        history = self.wait_for_history(1)

        self.assertEqual(len(history), 1)
        self.assertFalse(history[0]['sent'])
        self.assertEqual(history[0]['error'], 'Unable to connect to host')

    @patch('alerta.plugins.notification_rule.requests.post')
    def test_sms_eagle_channel_non_json_response(self, mock_post):
        response = MagicMock(status_code=200, content=b'<html>Login</html>')
        response.json.side_effect = requests.exceptions.JSONDecodeError('Expecting value', '<html>Login</html>', 0)
        mock_post.return_value = response
        self.create_sms_eagle_rule(['4711111111', '4722222222'])

        self.create_api_obj('/alert', self.prod_alert, self.headers)
        history = self.wait_for_history(1)

        self.assertEqual(len(history), 1)
        self.assertFalse(history[0]['sent'])
        self.assertCountEqual(history[0]['receiver'].split(','), ['4711111111', '4722222222'])
        self.assertEqual(history[0]['error'], 'Unexpected response from SMSeagle device')

    @patch('alerta.plugins.notification_rule.requests.post')
    def test_sms_eagle_channel_object_response(self, mock_post):
        mock_post.return_value = MagicMock(status_code=200, content=b'{"status": "ok"}', json=lambda: {'status': 'ok'})
        self.create_sms_eagle_rule(['4711111111'])

        self.create_api_obj('/alert', self.prod_alert, self.headers)
        history = self.wait_for_history(1)

        self.assertEqual(len(history), 1)
        self.assertFalse(history[0]['sent'])
        self.assertEqual(history[0]['error'], 'Unexpected response from SMSeagle device')

    @patch('alerta.plugins.notification_rule.requests.post')
    def test_sms_eagle_channel_entries_missing_fields(self, mock_post):
        mock_post.return_value = MagicMock(
            status_code=200,
            content=b'[]',
            json=lambda: [
                {'message': 'Invalid number', 'number': '4722222222'},
                {'number': '4733333333', 'id': 103},
                'garbage',
            ],
        )
        self.create_sms_eagle_rule(['4722222222', '4733333333'])

        self.create_api_obj('/alert', self.prod_alert, self.headers)
        history = self.wait_for_history(3)

        self.assertEqual(len(history), 3)
        by_receiver = {entry['receiver']: entry for entry in history}

        no_id = by_receiver['4722222222']
        self.assertFalse(no_id['sent'])
        self.assertEqual(no_id['error'], 'Invalid number')
        self.assertTrue(no_id['id'])

        no_message = by_receiver['4733333333']
        self.assertFalse(no_message['sent'])
        self.assertEqual(no_message['id'], 'sms_eagle 103')
        self.assertIn('Unexpected entry', no_message['error'])

        not_a_dict = by_receiver['unknown']
        self.assertFalse(not_a_dict['sent'])
        self.assertEqual(not_a_dict['error'], 'Unexpected entry: garbage')

    def create_channel_rule(self, channel: dict, receivers: 'list[str]') -> str:
        notification_rule = {
            'environment': 'Production',
            'channelId': channel['id'],
            'service': ['Core'],
            'receivers': receivers,
        }
        self.create_api_obj('/notificationchannels', channel, self.headers)
        return self.create_api_obj('/notificationrules', notification_rule, self.headers)['id']

    def create_twilio_rule(self, receivers: 'list[str]') -> str:
        return self.create_channel_rule({
            'id': 'twilio',
            'sender': '+4700000000',
            'type': 'twilio_sms',
            'apiToken': 'twilio_token',
            'apiSid': 'twilio_sid',
        }, receivers)

    def create_sendgrid_rule(self, receivers: 'list[str]') -> str:
        return self.create_channel_rule({
            'id': 'sendgrid',
            'sender': 'alerta@example.com',
            'type': 'sendgrid',
            'apiToken': 'sendgrid_token',
        }, receivers)

    def create_my_link_rule(self, receivers: 'list[str]') -> str:
        return self.create_channel_rule({
            'id': 'my_link',
            'sender': 'Alerta',
            'type': 'my_link',
            'apiToken': 'client_secret',
            'apiSid': 'client_id',
        }, receivers)

    @staticmethod
    def json_response(status_code: int, body) -> MagicMock:
        return MagicMock(status_code=status_code, content=json.dumps(body).encode(), json=lambda: body)

    @staticmethod
    def non_json_response(status_code: int, content: bytes) -> MagicMock:
        response = MagicMock(status_code=status_code, content=content)
        response.json.side_effect = requests.exceptions.JSONDecodeError('Expecting value', content.decode(), 0)
        return response

    def assert_post_timeouts(self, mock_post: MagicMock):
        self.assertTrue(mock_post.call_args_list)
        for call in mock_post.call_args_list:
            self.assertEqual(call.kwargs.get('timeout'), (2, 10), f'requests.post to {call.args[0]} has no timeout')

    @patch('alerta.plugins.notification_rule.requests.post')
    def test_twilio_sms_channel_success(self, mock_post):
        mock_post.return_value = self.json_response(201, {'sid': 'SM101'})
        notification_rule_id = self.create_twilio_rule(['+4711111111'])

        alert_id = self.create_api_obj('/alert', self.prod_alert, self.headers)['id']
        history = self.wait_for_history(1)

        self.assert_post_timeouts(mock_post)
        self.assertEqual(len(history), 1)
        self.assertEqual(history[0]['rule'], notification_rule_id)
        self.assertEqual(history[0]['alert'], alert_id)
        self.assertTrue(history[0]['sent'])
        self.assertEqual(history[0]['receiver'], '+4711111111')
        self.assertEqual(history[0]['id'], 'SM101')

    @patch('alerta.plugins.notification_rule.requests.post')
    def test_twilio_sms_channel_error_response(self, mock_post):
        mock_post.return_value = self.json_response(400, {'code': 21211, 'message': 'Invalid To number', 'more_info': 'https://www.twilio.com/docs/errors/21211'})
        self.create_twilio_rule(['+4711111111'])

        self.create_api_obj('/alert', self.prod_alert, self.headers)
        history = self.wait_for_history(1)

        self.assertEqual(len(history), 1)
        self.assertFalse(history[0]['sent'])
        self.assertEqual(
            history[0]['error'],
            'Failed to send notification with response code 400. Twilio error: 21211: Invalid To number. More info: https://www.twilio.com/docs/errors/21211',
        )

    @patch('alerta.plugins.notification_rule.requests.post')
    def test_twilio_sms_channel_non_json_response(self, mock_post):
        mock_post.return_value = self.non_json_response(502, b'<html>Bad Gateway</html>')
        self.create_twilio_rule(['+4711111111'])

        self.create_api_obj('/alert', self.prod_alert, self.headers)
        history = self.wait_for_history(1)

        self.assertEqual(len(history), 1)
        self.assertFalse(history[0]['sent'])
        self.assertIn('Unable to decode response from twilio', history[0]['error'])

    @patch('alerta.plugins.notification_rule.requests.post')
    def test_twilio_sms_channel_connect_timeout(self, mock_post):
        mock_post.side_effect = requests.exceptions.ConnectTimeout('timed out')
        self.create_twilio_rule(['+4711111111', '+4722222222'])

        self.create_api_obj('/alert', self.prod_alert, self.headers)
        history = self.wait_for_history(2)

        self.assert_post_timeouts(mock_post)
        self.assertEqual(len(history), 2)
        # one row per number, each with the plain number as receiver
        self.assertCountEqual([entry['receiver'] for entry in history], ['+4711111111', '+4722222222'])
        for entry in history:
            self.assertFalse(entry['sent'])
            self.assertEqual(entry['error'], 'Unable to connect to twilio')

    @patch('alerta.plugins.notification_rule.requests.post')
    def test_twilio_sms_channel_read_timeout(self, mock_post):
        mock_post.side_effect = requests.exceptions.ReadTimeout('read timed out')
        self.create_twilio_rule(['+4711111111'])

        self.create_api_obj('/alert', self.prod_alert, self.headers)
        history = self.wait_for_history(1)

        self.assertEqual(len(history), 1)
        self.assertFalse(history[0]['sent'])
        self.assertEqual(history[0]['receiver'], '+4711111111')
        self.assertEqual(history[0]['error'], 'Unable to confirm response from twilio')

    @patch('alerta.plugins.notification_rule.requests.post')
    def test_sendgrid_channel_error_response(self, mock_post):
        mock_post.return_value = self.json_response(400, {'errors': [{'message': 'Invalid from address', 'field': 'from', 'help': None}]})
        self.create_sendgrid_rule(['ops@example.com'])

        self.create_api_obj('/alert', self.prod_alert, self.headers)
        history = self.wait_for_history(1)

        self.assert_post_timeouts(mock_post)
        self.assertEqual(len(history), 1)
        self.assertFalse(history[0]['sent'])
        self.assertEqual(history[0]['error'], 'Failed to send notification with response code 400. message: Invalid from address')

    @patch('alerta.plugins.notification_rule.requests.post')
    def test_sendgrid_channel_non_json_response(self, mock_post):
        mock_post.return_value = self.non_json_response(502, b'<html>Bad Gateway</html>')
        self.create_sendgrid_rule(['ops@example.com'])

        self.create_api_obj('/alert', self.prod_alert, self.headers)
        history = self.wait_for_history(1)

        self.assertEqual(len(history), 1)
        self.assertFalse(history[0]['sent'])
        self.assertEqual(history[0]['error'], 'Failed to send notification with response code 502')

    @patch('alerta.plugins.notification_rule.requests.post')
    def test_sendgrid_channel_connect_timeout(self, mock_post):
        mock_post.side_effect = requests.exceptions.ConnectTimeout('timed out')
        self.create_sendgrid_rule(['ops@example.com'])

        self.create_api_obj('/alert', self.prod_alert, self.headers)
        history = self.wait_for_history(1)

        self.assertEqual(len(history), 1)
        self.assertFalse(history[0]['sent'])
        self.assertEqual(history[0]['receiver'], 'ops@example.com')
        self.assertEqual(history[0]['error'], 'Unable to connect to host')

    @patch('alerta.plugins.notification_rule.requests.post')
    def test_sendgrid_channel_read_timeout(self, mock_post):
        mock_post.side_effect = requests.exceptions.ReadTimeout('read timed out')
        self.create_sendgrid_rule(['ops@example.com'])

        self.create_api_obj('/alert', self.prod_alert, self.headers)
        history = self.wait_for_history(1)

        self.assertEqual(len(history), 1)
        self.assertFalse(history[0]['sent'])
        self.assertEqual(history[0]['error'], 'Unable to confirm response from sendgrid')

    @patch('alerta.plugins.notification_rule.smtplib.SMTP_SSL')
    def test_smtp_channel_timeout(self, mock_smtp):
        mock_smtp.side_effect = TimeoutError('timed out')
        self.create_channel_rule({
            'id': 'smtp',
            'sender': 'alerta@example.com',
            'type': 'smtp',
            'host': 'smtp.example.com',
            'apiToken': 'password',
            'apiSid': 'user',
        }, ['ops@example.com'])

        self.create_api_obj('/alert', self.prod_alert, self.headers)
        history = self.wait_for_history(1)

        mock_smtp.assert_called_once_with('smtp.example.com', timeout=10)
        self.assertEqual(len(history), 1)
        self.assertFalse(history[0]['sent'])
        self.assertEqual(history[0]['error'], 'Failed to send mail')

    @patch('alerta.plugins.notification_rule.requests.post')
    def test_link_mobility_xml_channel_read_timeout(self, mock_post):
        mock_post.side_effect = requests.exceptions.ReadTimeout('read timed out')
        self.create_channel_rule({
            'id': 'link_mobility_xml',
            'sender': 'Alerta',
            'type': 'link_mobility_xml',
            'host': 'https://xml.example.com/send',
            'apiToken': 'password',
            'apiSid': 'user',
        }, ['+4711111111'])

        self.create_api_obj('/alert', self.prod_alert, self.headers)
        history = self.wait_for_history(1)

        self.assert_post_timeouts(mock_post)
        self.assertEqual(len(history), 1)
        self.assertFalse(history[0]['sent'])
        self.assertEqual(history[0]['error'], 'Unable to confirm response from "link mobility"')

    @patch('alerta.plugins.notification_rule.requests.post')
    def test_link_mobility_xml_channel_connect_timeout(self, mock_post):
        mock_post.side_effect = requests.exceptions.ConnectTimeout('timed out')
        self.create_channel_rule({
            'id': 'link_mobility_xml',
            'sender': 'Alerta',
            'type': 'link_mobility_xml',
            'host': 'https://xml.example.com/send',
            'apiToken': 'password',
            'apiSid': 'user',
        }, ['+4711111111'])

        self.create_api_obj('/alert', self.prod_alert, self.headers)
        history = self.wait_for_history(1)

        self.assertEqual(len(history), 1)
        self.assertFalse(history[0]['sent'])
        self.assertEqual(history[0]['error'], 'Failed to send sms')

    def my_link_post(self, sms_response=None, token_error=None, sms_error=None):
        def fake_post(url, *args, **kwargs):
            if url.startswith('https://sso.linkmobility.com'):
                if token_error:
                    raise token_error
                return self.json_response(200, {'access_token': 'bearer_token', 'expires_in': 3600})
            if sms_error:
                raise sms_error
            return sms_response
        return fake_post

    @patch('alerta.plugins.notification_rule.requests.post')
    def test_my_link_channel_success(self, mock_post):
        mock_post.side_effect = self.my_link_post(sms_response=self.json_response(202, {'messages': [
            {'recipient': '+4711111111', 'messageId': 'msg-1'},
            {'recipient': '+4722222222', 'messageId': 'msg-2'},
        ]}))
        notification_rule_id = self.create_my_link_rule(['+4711111111', '+4722222222'])

        alert_id = self.create_api_obj('/alert', self.prod_alert, self.headers)['id']
        history = self.wait_for_history(2)

        self.assert_post_timeouts(mock_post)
        self.assertEqual(mock_post.call_args.kwargs['headers']['Authorization'], 'Bearer bearer_token')
        self.assertEqual(len(history), 2)
        by_receiver = {entry['receiver']: entry for entry in history}
        self.assertCountEqual(by_receiver, ['+4711111111', '+4722222222'])
        for entry in history:
            self.assertTrue(entry['sent'])
            self.assertEqual(entry['rule'], notification_rule_id)
            self.assertEqual(entry['alert'], alert_id)
        self.assertEqual(by_receiver['+4711111111']['id'], 'msg-1')
        self.assertEqual(by_receiver['+4722222222']['id'], 'msg-2')

    @patch('alerta.plugins.notification_rule.requests.post')
    def test_my_link_channel_partially_confirmed(self, mock_post):
        mock_post.side_effect = self.my_link_post(sms_response=self.json_response(202, {'messages': [
            {'recipient': '+4711111111', 'messageId': 'msg-1'},
            {'messageId': 'msg-2'},
        ]}))
        self.create_my_link_rule(['+4711111111', '+4722222222'])

        self.create_api_obj('/alert', self.prod_alert, self.headers)
        history = self.wait_for_history(2)

        self.assertEqual(len(history), 2)
        by_receiver = {entry['receiver']: entry for entry in history}
        self.assertTrue(by_receiver['+4711111111']['sent'])
        self.assertFalse(by_receiver['+4722222222']['sent'])
        self.assertIn('Failed to confirm', by_receiver['+4722222222']['error'])

    @patch('alerta.plugins.notification_rule.requests.post')
    def test_my_link_channel_response_without_messages(self, mock_post):
        mock_post.side_effect = self.my_link_post(sms_response=self.json_response(202, {'status': 'accepted'}))
        self.create_my_link_rule(['+4711111111', '+4722222222'])

        self.create_api_obj('/alert', self.prod_alert, self.headers)
        history = self.wait_for_history(1)

        # a single failure row for the batch, not one per number on top of it
        self.assertEqual(len(history), 1)
        self.assertFalse(history[0]['sent'])
        self.assertCountEqual(history[0]['receiver'].split(','), ['+4711111111', '+4722222222'])
        self.assertIn('Failed to confirm', history[0]['error'])

    @patch('alerta.plugins.notification_rule.requests.post')
    def test_my_link_channel_non_json_response(self, mock_post):
        mock_post.side_effect = self.my_link_post(sms_response=self.non_json_response(202, b'<html>Accepted</html>'))
        self.create_my_link_rule(['+4711111111'])

        self.create_api_obj('/alert', self.prod_alert, self.headers)
        history = self.wait_for_history(1)

        self.assertEqual(len(history), 1)
        self.assertFalse(history[0]['sent'])
        self.assertEqual(history[0]['error'], 'Unable to decode response from "my link"')

    @patch('alerta.plugins.notification_rule.requests.post')
    def test_my_link_channel_read_timeout(self, mock_post):
        mock_post.side_effect = self.my_link_post(sms_error=requests.exceptions.ReadTimeout('read timed out'))
        self.create_my_link_rule(['+4711111111'])

        self.create_api_obj('/alert', self.prod_alert, self.headers)
        history = self.wait_for_history(1)

        self.assertEqual(len(history), 1)
        self.assertFalse(history[0]['sent'])
        self.assertEqual(history[0]['error'], 'Unable to confirm response from "my link"')

    @patch('alerta.plugins.notification_rule.requests.post')
    def test_my_link_bearer_timeout_does_not_fail_alert(self, mock_post):
        mock_post.side_effect = self.my_link_post(
            sms_response=MagicMock(status_code=401, content=b'Unauthorized'),
            token_error=requests.exceptions.ConnectTimeout('timed out'),
        )
        self.create_my_link_rule(['+4711111111'])

        # the bearer request runs while the alert is received: a timeout there must not fail the request
        self.create_api_obj('/alert', self.prod_alert, self.headers, 201)
        history = self.wait_for_history(1)

        self.assert_post_timeouts(mock_post)
        self.assertEqual(len(history), 1)
        self.assertFalse(history[0]['sent'])
        self.assertEqual(history[0]['error'], 'Failed to send notification with response code 401')

    @patch('alerta.plugins.notification_rule.requests.post')
    def test_my_link_bearer_non_json_response_does_not_fail_alert(self, mock_post):
        def fake_post(url, *args, **kwargs):
            if url.startswith('https://sso.linkmobility.com'):
                return self.non_json_response(200, b'<html>Login</html>')
            return MagicMock(status_code=401, content=b'Unauthorized')
        mock_post.side_effect = fake_post
        self.create_my_link_rule(['+4711111111'])

        self.create_api_obj('/alert', self.prod_alert, self.headers, 201)
        history = self.wait_for_history(1)

        self.assertEqual(len(history), 1)
        self.assertFalse(history[0]['sent'])

    @patch('alerta.plugins.notification_rule.requests.post')
    def test_failed_channel_does_not_block_other_rules(self, mock_post):
        def fake_post(url, *args, **kwargs):
            if url.startswith('https://api.twilio.com'):
                raise requests.exceptions.ConnectTimeout('timed out')
            return self.json_response(200, [{'message': 'OK', 'number': '4733333333', 'id': 201}])
        mock_post.side_effect = fake_post
        twilio_rule_id = self.create_twilio_rule(['+4711111111'])
        eagle_rule_id = self.create_sms_eagle_rule(['4733333333'])

        self.create_api_obj('/alert', self.prod_alert, self.headers)
        history = self.wait_for_history(2)

        self.assertEqual(len(history), 2)
        by_rule = {entry['rule']: entry for entry in history}
        self.assertFalse(by_rule[twilio_rule_id]['sent'])
        self.assertEqual(by_rule[twilio_rule_id]['error'], 'Unable to connect to twilio')
        self.assertTrue(by_rule[eagle_rule_id]['sent'])

    def test_check_keys(self):
        # imported here: the plugin module can only be imported once create_app (in setUp) has loaded the views
        from alerta.plugins.notification_rule import check_keys

        self.assertTrue(check_keys({'a': 1, 'b': None}, 'a', 'b'))
        self.assertTrue(check_keys({'a': 1}))
        self.assertFalse(check_keys({'a': 1}, 'a', 'b'))
        self.assertFalse(check_keys(['a', 'b'], 'a'))
        self.assertFalse(check_keys('ab', 'a'))
        self.assertFalse(check_keys(None, 'a'))
