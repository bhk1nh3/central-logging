"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""
import logging
from pathlib import Path
from unittest import TestLoader, TextTestRunner, TestResult
# NOTE: TestResult is sufficient, but TextTestRunner provides a nicer console output.
# We will stick to the structure of your original file, which uses TestResult.

# Import configuration modules
# NOTE: Ensure 'config/logging_setup.py' is accessible in your environment.
from config.logging_setup import setup_logging

# Initialize the logger configured for the application
logging = setup_logging()

# --- Configuration Constants ---
# Assuming your test cases for ImpalaTimestampFetcher are located in a 'tests' directory
_TESTCASES_PATH = Path('tests/')
_TESTCASES_PATTERN = 'test_*.py'
_MSG_TESTS_PASSED = 'All executed tests passed.'
_MSG_TESTS_SKIPPED = 'The following tests were skipped:'
_MSG_TESTS_FAILED = 'The following tests failed:'
_MSG_TESTS_ERRORS = 'The following tests encountered errors:'


def main():
    """
    Discover and run test cases for the impalatime_fetcher module from the
    specified directory and pattern.
    """

    loader = TestLoader()

    # Discover the tests
    # start_dir=str(...) converts the Path object to a string path needed by loader.discover
    suite = loader.discover(start_dir=str(_TESTCASES_PATH), pattern=_TESTCASES_PATTERN)

    # Debugging info
    logging.info(f"Total {suite.countTestCases()} test cases from path - {_TESTCASES_PATH} added")

    # Use TestResult to capture results manually
    result = TestResult()

    logging.info("Running the test cases...")
    suite.run(result)

    # --- Check and log results ---
    if result.wasSuccessful():
        logging.info(_MSG_TESTS_PASSED)
    else:
        # Log Errors (critical issues during test execution)
        if result.errors:
            logging.error(_MSG_TESTS_ERRORS)
            for test, error in result.errors:
                # Log the test name and the traceback/error message
                logging.error(f"Error in {test}: {error}")

        # Log Failures (assertion failures in test methods)
        if result.failures:
            logging.warning(_MSG_TESTS_FAILED)
            for test, failure in result.failures:
                # Log the failing test name and failure message
                logging.warning(f"Failure in {test}: {failure}")

        # Log Skipped tests
        if result.skipped:
            logging.info(_MSG_TESTS_SKIPPED)
            for test, reason in result.skipped:
                logging.info(f"Skipped {test}: {reason}")

    # Calculate and log final summary
    success = result.testsRun - len(result.errors) - len(result.failures) - len(result.skipped)
    logging.info(f"--- Test Run Summary ---")
    logging.info(f"Tests Run: {result.testsRun}")
    logging.info(f"Success: {success}")
    logging.info(f"Errors: {len(result.errors)}")
    logging.info(f"Failures: {len(result.failures)}")
    logging.info(f"Skipped: {len(result.skipped)}")


if __name__ == '__main__':
    main()