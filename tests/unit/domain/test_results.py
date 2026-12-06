from connector.tools.domain.results import ContentPart, PartKind, flatten_content, truncate_text


def test_flatten_joins_text_with_blank_lines() -> None:
    parts = [ContentPart(PartKind.TEXT, text="one"), ContentPart(PartKind.TEXT, text="two")]
    assert flatten_content(parts) == "one\n\ntwo"
    assert flatten_content([]) == ""


def test_flatten_links_images_and_others() -> None:
    parts = [
        ContentPart(PartKind.TEXT, text="intro"),
        ContentPart(PartKind.RESOURCE_LINK, uri="https://n.example/p1", title="Plan"),
        ContentPart(PartKind.RESOURCE_LINK, uri="https://n.example/p2"),
        ContentPart(PartKind.IMAGE),
        ContentPart(PartKind.OTHER),
    ]
    assert flatten_content(parts) == (
        "intro\n\n[link] Plan — https://n.example/p1\n\n[link] https://n.example/p2\n\n[image omitted]\n\n[content omitted]"
    )


def test_short_text_is_untouched() -> None:
    assert truncate_text("hello", 5) == ("hello", False, 5)
    assert truncate_text("", 10) == ("", False, 0)


def test_cut_at_the_limit_without_a_newline() -> None:
    assert truncate_text("abcdefghij", 4) == ("abcd", True, 10)


def test_cut_at_the_last_newline_in_the_last_fifth() -> None:
    text = "a" * 85 + "\n" + "b" * 50  # newline at index 85, window 100 -> in the last 20%
    out, truncated, total = truncate_text(text, 100)
    assert out == "a" * 85 and truncated and total == len(text)


def test_an_early_newline_is_ignored() -> None:
    text = "a" * 10 + "\n" + "b" * 200
    out, _, _ = truncate_text(text, 100)
    assert len(out) == 100


def test_boundary_of_the_last_fifth() -> None:
    at_80 = "a" * 80 + "\n" + "b" * 100
    assert truncate_text(at_80, 100)[0] == "a" * 80
    at_79 = "a" * 79 + "\n" + "b" * 100
    assert len(truncate_text(at_79, 100)[0]) == 100


def test_never_splits_a_surrogate_pair() -> None:
    pair = chr(0xD83D) + chr(
        0xDE00
    )  # a surrogate pair held as two code points (a lenient decoder can produce it)
    text = "a" * 9 + pair + "tail"
    out, truncated, _ = truncate_text(text, 10)
    assert truncated and out == "a" * 9


def test_whole_emoji_code_points_are_kept_or_dropped_whole() -> None:
    text = "x" * 5 + "\U0001f600" * 10
    out, _, _ = truncate_text(text, 8)
    assert out == "xxxxx" + "\U0001f600" * 3


def test_zero_and_negative_limits() -> None:
    assert truncate_text("abc", 0) == ("", True, 3)
    assert truncate_text("abc", -1) == ("", True, 3)
    assert truncate_text("", 0) == ("", False, 0)
