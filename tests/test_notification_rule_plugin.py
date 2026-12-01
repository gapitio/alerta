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
        self.assertEqual(history[0]['error'], '{"error": "Unauthorized"}')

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
