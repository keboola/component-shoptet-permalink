'''
Created on 12. 11. 2018

@author: esner
'''
import os
import unittest
from pathlib import Path

import mock
from freezegun import freeze_time
from keboola.component.exceptions import UserException

from component import Component


class TestComponent(unittest.TestCase):

    def setUp(self) -> None:
        data_folder = Path(__file__).parent.joinpath('sample-config').as_posix()
        os.environ['KBC_DATADIR'] = data_folder
        self.component = Component()
    # set global time to 2010-10-10 - affects functions like datetime.now()
    @freeze_time("2010-10-10")
    # set KBC_DATADIR env to non-existing dir
    @mock.patch.dict(os.environ, {'KBC_DATADIR': './non-existing-dir'})
    def test_run_no_cfg_fails(self):
        with self.assertRaises(ValueError):
            comp = Component()
            comp.run()

    def test_add_date_to_url(self):
        url = 'https://www.eshop.cz/expourlorders.csv?patternId=144&dateFrom=2018-1-1&dateUntil=2018-12-31&hash=1234'

        expected = 'https://www.eshop.cz/expourlorders.csv?patternId=144&dateFrom=2020-01-01&dateUntil=2021-01-01' \
                   '&hash=1234'
        changed = self.component._add_date_url_parameters(url, '2020-01-01', '2021-01-01')
        self.assertEqual(changed, expected)

    # regression test: an unparseable "date_since"/"date_to" value used to make the
    # underlying date-parsing helper return None internally, which crashed run() with
    # an opaque "unsupported operand type(s) for -: 'datetime.datetime' and 'NoneType'"
    # TypeError (exit code 2) instead of a clear, user-actionable error.
    @mock.patch.dict(os.environ, {
        'KBC_DATADIR': Path(__file__).parent.joinpath('sample-config-invalid-date').as_posix()
    })
    def test_run_unparseable_date_since_raises_user_exception(self):
        component = Component()
        with self.assertRaisesRegex(UserException, "Cannot parse the configured date range"):
            component.run()

    # regression test: an "additional_data" row without a "url" used to crash run() with
    # a bare KeyError: 'url', which the platform reports as an opaque internal error
    # (exit code 2) with no message for the user. It must now fail as a UserException
    # (exit code 1) that names the offending row and the missing field.
    @mock.patch.dict(os.environ, {
        'KBC_DATADIR': Path(__file__).parent.joinpath('sample-config-incomplete-additional-data').as_posix()
    })
    def test_run_additional_data_without_url_raises_user_exception(self):
        component = Component()
        with self.assertRaisesRegex(UserException, r"Additional data item #1 is missing the required 'url' field"):
            component.run()

    def test_check_urls_complete_additional_data_passes(self):
        params = {
            'additional_data': [
                {'name': 'store_visitors', 'url': 'https://www.example.com/export/store_visitors.csv'}
            ]
        }
        # a fully filled-in row must keep passing validation exactly as before
        self.component._check_urls(params)

    def test_check_urls_invalid_additional_data_url_keeps_original_message(self):
        # a row that has a "url" must keep its previous handling: the pre-existing
        # "not a valid url" error, not the new missing-field one
        for url in ('https://www.example.com/export/store_visitors.xml', ''):
            with self.subTest(url=url):
                params = {'additional_data': [{'name': 'store_visitors', 'url': url}]}
                with self.assertRaisesRegex(UserException, "is not a valid url"):
                    self.component._check_urls(params)


if __name__ == "__main__":
    # import sys;sys.argv = ['', 'Test.testName']
    unittest.main()
