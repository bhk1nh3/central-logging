from pathlib import Path
from unittest import TestLoader, TestResult

from config.logging_setup import setup_logging

logging = setup_logging()

_TESTCASES_PATH = Path('tests/')
_TESTCASES_PATTERN = 'test_*.py'
_MSG_TESTS_PASSED = 'All executed tests passed.'
_MSG_TESTS_SKIPPED = 'The following tests were skipped:'
_MSG_TESTS_FAILED = 'The following tests failed:'
_MSG_TESTS_ERRORS = 'The following tests encountered errors:'


def main():
    loader = TestLoader()

    suite = loader.discover(start_dir=str(_TESTCASES_PATH), pattern=_TESTCASES_PATTERN)
    logging.info(' '.join(['Automatically added', str(suite.countTestCases()), 'test cases from path',
                           str(_TESTCASES_PATH)]))
    result = TestResult()
    logging.info("Running the test cases")
    suite.run(result=result)
    if result.wasSuccessful():
        logging.info(_MSG_TESTS_PASSED)
    else:
        logging.error(_MSG_TESTS_ERRORS)
        for error in result.errors:
            logging.error(f"Error: {error}")

        logging.warning(_MSG_TESTS_FAILED)
        for failure in result.failures:
            logging.warning(f"Failure: {failure}")
    logging.info(' '.join([f"Tests: {result.testsRun}",
                           f"Errors: {len(result.errors)}",
                           f"Failures: {len(result.failures)}",
                           f"Skipped: {len(result.skipped)}"]))


if __name__ == '__main__':
    main()
