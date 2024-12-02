"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

from pathlib import Path
from unittest import TestLoader, TestResult
import sys
import os

sys.path.append(os.getcwd())
from config.logging_setup import setup_logging
import sys
import os
 
sys.path.append(os.getcwd())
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

    This function uses unittest's TestLoader to find and load test cases based on the
    provided path and pattern. It then executes the tests and logs the results, including
    the number of tests run, successes, errors, failures, and skipped tests.

    Logs the outcome of the test run, including detailed error and failure messages if any.
    """
    loader = TestLoader()
    suite = loader.discover(start_dir=str(_TESTCASES_PATH), pattern=_TESTCASES_PATTERN)

    logging.info(f"Total {suite.countTestCases()} test cases from path - {_TESTCASES_PATH} added")

    result = TestResult()
    logging.info("Running the test cases")
    suite.run(result)

    if result.wasSuccessful():
        logging.info(_MSG_TESTS_PASSED)
    else:
        if result.errors:
            logging.error(_MSG_TESTS_ERRORS)
            for error in result.errors:
                logging.error(f"Error: {error}")
        if result.failures:
            logging.warning(_MSG_TESTS_FAILED)
            for failure in result.failures:
                logging.warning(f"Failure: {failure}")

    success = result.testsRun - len(result.errors) - len(result.failures) - len(result.skipped)
    logging.info(f"Tests: {result.testsRun} "
                 f"Success: {success} "
                 f"Errors: {len(result.errors)} "
                 f"Failures: {len(result.failures)} "
                 f"Skipped: {len(result.skipped)}")


if __name__ == '__main__':
    main()
