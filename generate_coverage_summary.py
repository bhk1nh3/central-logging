import json
from pathlib import Path

COVERAGE_FILE = "coverage.json"
TARGET_FOLDER = "map/pipeline_monitor/pipeline_monitor_scripts"
THRESHOLD = 80


def health_icon(line_rate: float) -> str:
    if line_rate >= THRESHOLD:
        return "✔"
    elif line_rate >= 50:
        return "➖"
    return "❌"


def calculate_rate(covered: int, total: int) -> float:
    """
    Calculate coverage percentage safely.
    """
    return (covered / total) * 100 if total else 0


def is_valid_source_file(file_path: str) -> bool:
    normalized = file_path.replace("\\", "/")

    if not normalized.startswith(TARGET_FOLDER):
        return False

    if normalized.endswith("__init__.py"):
        return False

    if "/tests/" in normalized:
        return False

    if not normalized.endswith(".py"):
        return False

    return True


with open(COVERAGE_FILE, "r", encoding="utf-8") as f:
    data = json.load(f)



print("| File | Line Rate | Branch Rate | Complexity | Health |")
print("|---|---:|---:|---:|:---:|")

total_covered_lines = 0
total_statements = 0
total_covered_branches = 0
total_branches = 0

for file_path, file_data in sorted(data["files"].items()):
    normalized_path = file_path.replace("\\", "/")

    if not is_valid_source_file(normalized_path):
        continue

    summary = file_data["summary"]

    covered_lines = summary.get("covered_lines", 0)
    statements = summary.get("num_statements", 0)
    covered_branches = summary.get("covered_branches", 0)
    branches = summary.get("num_branches", 0)

    line_rate = calculate_rate(covered_lines,statements)
    branch_rate = calculate_rate(covered_branches,branches)

    file_name = Path(normalized_path).name

    print(
        f"| {file_name} | "
        f"{round(line_rate)}% ({covered_lines} / {statements}) | "
        f"{round(branch_rate)}% ({covered_branches} / {branches}) | "
        f"0 | "
        f"{health_icon(line_rate)} |"
    )

    total_covered_lines += covered_lines
    total_statements += statements
    total_covered_branches += covered_branches
    total_branches += branches


summary_line_rate = calculate_rate(total_covered_lines , total_statements)
summary_branch_rate = calculate_rate(total_covered_branches , total_branches)

print(
    f"| Summary | "
    f"{round(summary_line_rate)}% ({total_covered_lines} / {total_statements}) | "
    f"{round(summary_branch_rate)}% ({total_covered_branches} / {total_branches}) | "
    f"0 | "
    f"{health_icon(summary_line_rate)} |"
)
