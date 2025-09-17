"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""
import main


class TestMain(unittest.TestCase):
    def setUp(self):
        # Sample configuration data to use in tests
        self.mock_config_data = {
            'clusters': [
                {'name': 'ClusterA', 'host': 'hostA', 'port': 21050},
                {'name': 'ClusterB', 'host': 'hostB', 'port': 21050}
            ]
        }

    @patch('main.ImpalaTimestampFetcher')
    @patch('main.yaml.safe_load')
    @patch('builtins.open', new_callable=MagicMock)
    @patch('main.Thread')
    def test_successful_execution(self, MockThread, mock_open, mock_yaml_load, MockFetcher):
        """Test the main function with a valid config and successful fetch."""
        mock_yaml_load.return_value = self.mock_config_data

        # Mock the threads to prevent them from actually running
        mock_thread_instance = Mock()
        MockThread.return_value = mock_thread_instance

        # We need to mock the system() call to prevent kinit from running
        with patch('main.system'):
            main.if_name_main()  # Call the main execution block

        mock_yaml_load.assert_called_once()
        self.assertEqual(MockThread.call_count, len(self.mock_config_data['clusters']))

        # Verify that all threads were started and joined
        for call in MockThread.call_args_list:
            args, _ = call
            self.assertEqual(args[0].__name__, 'main_func')
            self.assertIn(args[1][0]['name'], ['ClusterA', 'ClusterB'])

        self.assertEqual(mock_thread_instance.start.call_count, 2)
        self.assertEqual(mock_thread_instance.join.call_count, 2)

    @patch('main.yaml.safe_load', side_effect=yaml.YAMLError("YAML error"))
    @patch('builtins.open', new_callable=MagicMock)
    def test_yaml_error(self, mock_open, mock_yaml_load):
        """Test handling of an invalid YAML file."""
        with self.assertRaises(SystemExit):
            with patch('main.logger.error') as mock_logger_error:
                main.if_name_main()
                mock_logger_error.assert_called_once()

    @patch('main.os.path.exists', return_value=False)
    @patch('builtins.open', side_effect=FileNotFoundError)
    def test_config_file_not_found(self, mock_open, mock_exists):
        """Test handling when the config file does not exist."""
        with self.assertRaises(SystemExit):
            with patch('main.logger.error') as mock_logger_error:
                main.if_name_main()
                mock_logger_error.assert_called_once()
                self.assertIn("not found", mock_logger_error.call_args[0][0])


if __name__ == '__main__':
    unittest.main()