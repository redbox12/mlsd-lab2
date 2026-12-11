def to_dict(results):
    """Список (item_id, window_end, views) в словарь.

    Одно окно не должно выдаваться дважды, иначе это ошибка потока.
    """
    table = {}
    for row in results:
        key = (row[0], row[1])
        if key in table:
            raise ValueError("окно выдано дважды: " + str(key))
        table[key] = row[2]
    return table


def compare(expected, actual, max_examples=5):
    """Сравнивает два словаря (item_id, window_end): views."""
    matched = 0
    mismatched = 0
    only_expected = 0
    only_actual = 0
    examples = []

    for key in expected:
        if key not in actual:
            only_expected = only_expected + 1
            if len(examples) < max_examples:
                examples.append({"key": list(key), "expected": expected[key]})
        elif expected[key] == actual[key]:
            matched = matched + 1
        else:
            mismatched = mismatched + 1
            if len(examples) < max_examples:
                examples.append(
                    {"key": list(key), "expected": expected[key], "actual": actual[key]}
                )
    for key in actual:
        if key not in expected:
            only_actual = only_actual + 1
            if len(examples) < max_examples:
                examples.append({"key": list(key), "actual": actual[key]})

    differences = mismatched + only_expected + only_actual
    return {
        "expected_windows": len(expected),
        "actual_windows": len(actual),
        "matched": matched,
        "mismatched": mismatched,
        "only_expected": only_expected,
        "only_actual": only_actual,
        "differences": differences,
        "equal": differences == 0,
        "examples": examples,
    }
