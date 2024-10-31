"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""
import logging
import os
from pathlib import Path
from unittest import TestLoader, TestResult

from config.logging_setup import setup_logging
from modules.cluster_functions import PROXIES

logging = setup_logging()

_TESTCASES_PATH = Path('tests/')
_TESTCASES_PATTERN = 'test_*.py'
_MSG_TESTS_PASSED = 'All executed tests passed.'
_MSG_TESTS_SKIPPED = 'The following tests were skipped:'
_MSG_TESTS_FAILED = 'The following tests failed:'
_MSG_TESTS_ERRORS = 'The following tests encountered errors:'


def main():
    """
    Discover and run test cases from a specified directory and pattern.
    """
    if not PROXIES and os.name == 'nt':
        logging.info("Enable proxy in cluster function to perform all the test cases")
        raise SystemExit

    loader = TestLoader()
    suite = loader.discover(start_dir=str(_TESTCASES_PATH), pattern=_TESTCASES_PATTERN)

    # Debugging info
    logging.info(f"Total {suite.countTestCases()} test cases from path - {_TESTCASES_PATH} added")

    result = TestResult()

    logging.info("Running the test cases")
    suite.run(result)

    # Check and log results
    if result.wasSuccessful():
        logging.info(_MSG_TESTS_PASSED)
    else:
        if result.errors:
            logging.error(_MSG_TESTS_ERRORS)
            for test, error in result.errors:
                logging.error(f"Error in {test}: {error}")
        if result.failures:
            logging.warning(_MSG_TESTS_FAILED)
            for test, failure in result.failures:
                logging.warning(f"Failure in {test}: {failure}")
        if result.skipped:
            logging.info(_MSG_TESTS_SKIPPED)
            for test, reason in result.skipped:
                logging.info(f"Skipped {test}: {reason}")

    success = result.testsRun - len(result.errors) - len(result.failures) - len(result.skipped)
    logging.info(f"Tests: {result.testsRun} "
                 f"Success: {success} "
                 f"Errors: {len(result.errors)} "
                 f"Failures: {len(result.failures)} "
                 f"Skipped: {len(result.skipped)}")


if __name__ == '__main__':
    main()
