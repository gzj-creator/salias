#!/usr/bin/env python3
"""冻结函数体与热路径结构体的文本对比（spec code-simplification 任务 1.3，设计 D2）。

用法：
  python3 tools/disasm_check/frozen_body_check.py --baseline-tree build/baseline-v6.2.0 \\
      --candidate-tree . --list tools/disasm_check/frozen_functions.txt \\
      --out build/disasm/<标签>/frozen-body.txt

清单格式、提取规则与机械改名表以清单文件头为准（tools/disasm_check/frozen_functions.txt）。本脚本
只用其中的类别、基线文件、当前文件、定位正则与备注五列，反汇编覆盖列由 disasm_compare.py 使用。

- 定位：定位正则以 re.MULTILINE 编译，对整个文件文本 finditer，在基线文件与当前文件中都必须恰好
  匹配一次；匹配起点必须是所在行的第一个代码记号。
- fn 项：从匹配起点提取"声明 + 函数体"到函数体的 "}"，体内注释一并保留；类、结构体与枚举
  （CommitSpan、PollMessageBuffer、Order）提取到类型体的 "}"；"= default;"、"= delete;" 声明
  提取到 ";"。构造函数成员初始化列表里的 x_{...} 与参数默认值里的 {} 不会被当成函数体。
- struct 项：只取类体第一层的非静态数据成员声明（保留类型、名称、默认成员初始化器与 alignas），
  跳过成员函数（含 "= default;"、"= delete;"）、using、typedef、static、friend、模板、嵌套类型、
  访问说明符与注释；每条声明去掉注释、连续空白压成一个空格后比较。类体第一层的预处理指令也作为
  一条参与比较。
- 配对括号时跳过注释、字符串（含原始字符串）、字符字面量与预处理指令中的括号；数字分隔符
  （1'000'000）不是字符字面量。
- 比较前按清单 "#rename" 行的顺序对基线与当前两侧都做带词边界的替换（替换是幂等的，所以 W4 前后
  都适用），然后逐字比较。
- 备注含"允许变更"的项照常比较并报告差异，但不计入差异总数，也不影响退出码。

报告写到 --out：逐项给出结论、两侧位置与差异，struct 项另列出比较的数据成员；最后一行是
"差异总数：N"，N 为不一致项与错误项（定位或提取失败、清单行格式错误）之和；允许变更项的差异与
提取错误不计入，但它的清单行格式错误照样计入。
标准输出只打印非一致项与汇总。脚本只读输入，只写 --out。

退出码：0 差异总数为 0；1 差异总数非 0；2 参数、清单或改名表错误（此时不写 --out）。
兼容 Python 3.9。
"""
from __future__ import annotations

import argparse
import bisect
import difflib
import re
import sys
from pathlib import Path, PurePosixPath
from typing import Dict, List, Optional, Sequence, Tuple

LIST_FIELDS = 7
CATEGORIES = ("fn", "struct")
NAME_SEPARATOR = "；"
ALLOWED_CHANGE = "允许变更"
SECTION_PREFIX = "# ──"
BASELINE, CANDIDATE = "基线", "当前"


class FatalError(Exception):
    """参数、清单或改名表错误：打印到标准错误，退出码 2。"""


class ExtractError(Exception):
    """单项的定位或提取失败：记为该项的错误。"""


# ───────────────────────────── 清单与改名表 ─────────────────────────────


class Renamer:
    """清单 "#rename" 行的机械改名表：按顺序做带词边界的替换，基线与当前两侧都套用。"""

    def __init__(self, rules: Sequence[Tuple[int, str, str]]) -> None:
        if not rules:
            raise FatalError("清单中没有 #rename 行，无法确定机械改名表")
        self.rules = list(rules)
        self._patterns = [(self._pattern(old), new) for _, old, new in self.rules]
        self._validate()

    @staticmethod
    def _pattern(old: str):
        return re.compile(r"(?<!\w)" + re.escape(old) + r"(?!\w)")

    def apply(self, text: str) -> str:
        for pattern, new in self._patterns:
            text = pattern.sub(lambda _match, new=new: new, text)
        return text

    def _validate(self) -> None:
        first_line: Dict[str, int] = {}
        for lineno, old, new in self.rules:
            if not old or not new or old != old.strip() or new != new.strip() or old == new:
                raise FatalError(f"清单第 {lineno} 行：#rename 的旧名与新名不能为空、不能带首尾空白，"
                                 "也不能相同")
            if old in first_line:
                raise FatalError(f"清单第 {lineno} 行：旧名 {old} 与第 {first_line[old]} 行重复")
            first_line[old] = lineno
        # 先替换的旧名若出现在后面的旧名里，后面那条就再也匹配不到（例如 flow::Message 排在
        # salias::flow::Message 之前会得到 salias::salias::Message）。
        for index, (lineno, old, _new) in enumerate(self.rules):
            pattern = self._patterns[index][0]
            for later_lineno, later_old, _later_new in self.rules[index + 1:]:
                if pattern.search(later_old):
                    raise FatalError(f"清单第 {later_lineno} 行：旧名 {later_old} 含有第 {lineno} 行的"
                                     f"旧名 {old}，应排在它前面")
        # 两侧都替换的前提是幂等：新名不能再被改名表替换。
        for lineno, _old, new in self.rules:
            if self.apply(new) != new:
                raise FatalError(f"清单第 {lineno} 行：新名 {new} 会被改名表再次替换，替换不幂等")


class Entry:
    """清单中的一项。"""

    def __init__(self, lineno: int, fields: Sequence[str], section: str) -> None:
        self.lineno = lineno
        self.section = section
        padded = list(fields)[:LIST_FIELDS] + ["-"] * (LIST_FIELDS - len(fields))
        (self.category, self.source, self.baseline_file, self.candidate_file, self.regex,
         self.coverage, self.note) = padded
        self.name = self.note.split(NAME_SEPARATOR, 1)[0].strip()
        self.allowed = ALLOWED_CHANGE in self.note
        self.problem: Optional[str] = None
        if len(fields) != LIST_FIELDS:
            self.problem = f"字段数为 {len(fields)}，应为 {LIST_FIELDS}（字段之间用一个制表符分隔）"
            self.name = f"清单第 {lineno} 行"

    @property
    def label(self) -> str:
        return f"{self.category} {self.source} {self.name}"


def _valid_relative(rel: str) -> bool:
    if not rel or rel == "-" or "\\" in rel:
        return False
    path = PurePosixPath(rel)
    return not path.is_absolute() and ".." not in path.parts and str(path) == rel


def _entry_problem(entry: Entry, first_line: Dict[str, int]) -> Optional[str]:
    if entry.category not in CATEGORIES:
        return f"类别 {entry.category!r} 无效，应为 fn 或 struct"
    if not entry.name or entry.name == "-":
        return "备注第一段（条目名）为空"
    if entry.name in first_line:
        return f"条目名与清单第 {first_line[entry.name]} 行重复"
    first_line[entry.name] = entry.lineno
    for label, rel in (("基线文件", entry.baseline_file), ("当前文件", entry.candidate_file)):
        if not _valid_relative(rel):
            return f"{label} {rel!r} 不是树内的规范相对路径"
    if not entry.regex or entry.regex == "-":
        return "定位正则为空"
    return None


def parse_list(path: Path) -> Tuple[List[Tuple[int, str, str]], List[Entry]]:
    try:
        with open(path, "r", encoding="utf-8-sig") as handle:
            lines = handle.read().splitlines()
    except (OSError, UnicodeDecodeError) as exc:
        raise FatalError(f"无法读取清单 {path}：{exc}") from exc
    rules: List[Tuple[int, str, str]] = []
    entries: List[Entry] = []
    first_line: Dict[str, int] = {}
    section = ""
    for lineno, line in enumerate(lines, 1):
        if line.startswith("#rename"):
            parts = line.split("\t")
            if len(parts) != 3 or parts[0] != "#rename":
                raise FatalError(f'清单第 {lineno} 行：改名行应为 "#rename<TAB>旧名<TAB>新名"')
            rules.append((lineno, parts[1], parts[2]))
            continue
        if line.startswith(SECTION_PREFIX):
            section = line[1:].strip()
            continue
        if not line.strip() or line.startswith("#"):
            continue
        entry = Entry(lineno, line.split("\t"), section)
        if entry.problem is None:
            entry.problem = _entry_problem(entry, first_line)
        entries.append(entry)
    if not entries:
        raise FatalError(f"清单 {path} 中没有条目")
    return rules, entries


# ───────────────────────────── 词法 ─────────────────────────────

ID, NUM, STR, CHR, COM, PP, PUNCT = "id", "num", "str", "chr", "comment", "pp", "punct"
_NON_CODE = (COM, PP)
Token = Tuple[str, int, int, str]  # (类别, 起点, 终点, 文本)

_ID_RE = re.compile(r"[^\W\d]\w*")
# pp-number：数字分隔符 ' 后面紧跟数字或字母时属于数字本身，不是字符字面量。
_NUM_RE = re.compile(r"\.?\d(?:[eEpP][+-]|'[0-9A-Za-z_]|[0-9A-Za-z_.])*")
_SPACE_RE = re.compile(r"[ \t\f\v\r]+")
_NEWLINE_RE = re.compile(r"\n")
_RAW_OPEN_RE = re.compile(r'"([^ ()\\\t\v\f\r\n]{0,16})\(')
_RAW_PREFIXES = frozenset(("R", "u8R", "uR", "UR", "LR"))
_ENCODING_PREFIXES = frozenset(("u8", "u", "U", "L"))
_MULTI_PUNCT = ("...", "::", "->")


def _line_end(text: str, i: int) -> int:
    k = text.find("\n", i)
    return len(text) if k < 0 else k


def _quoted_end(text: str, i: int) -> Optional[int]:
    """text[i] 是引号；返回闭合引号之后的位置，同一行内没有闭合时返回 None。"""
    quote = text[i]
    j, n = i + 1, len(text)
    while j < n:
        c = text[j]
        if c == "\\":
            j += 2
        elif c == quote:
            return j + 1
        elif c == "\n":
            return None
        else:
            j += 1
    return None


def _line_comment_end(text: str, i: int) -> int:
    """// 注释的终点（不含换行）；行尾反斜杠续行时注释延续到下一行。"""
    j = i
    while True:
        k = text.find("\n", j)
        if k < 0:
            return len(text)
        back = k - 1
        if back > i + 1 and text[back] == "\r":
            back -= 1
        if back > i + 1 and text[back] == "\\":
            j = k + 1
            continue
        return k


def _block_comment_end(text: str, i: int) -> int:
    k = text.find("*/", i + 2)
    return len(text) if k < 0 else k + 2


def _directive_end(text: str, i: int) -> int:
    """预处理指令的终点（不含换行）：处理反斜杠续行、注释与引号。"""
    j, n = i + 1, len(text)
    while j < n:
        c = text[j]
        if c == "\n":
            return j
        if c == "\\" and text.startswith("\r\n", j + 1):
            j += 3
        elif c == "\\" and text.startswith("\n", j + 1):
            j += 2
        elif text.startswith("//", j):
            return _line_comment_end(text, j)
        elif text.startswith("/*", j):
            j = _block_comment_end(text, j)
        elif c == '"' or c == "'":
            k = _quoted_end(text, j)
            j = j + 1 if k is None else k
        else:
            j += 1
    return n


def _raw_string_end(text: str, quote: int) -> int:
    match = _RAW_OPEN_RE.match(text, quote)
    if match is None:
        k = _quoted_end(text, quote)
        return _line_end(text, quote) if k is None else k
    closing = ")" + match.group(1) + '"'
    k = text.find(closing, match.end())
    return len(text) if k < 0 else k + len(closing)


def lex(text: str, directives: bool = True) -> List[Token]:
    """把 C++ 源码切成记号。注释、字符串、字符字面量与预处理指令各是一个记号。"""
    tokens: List[Token] = []
    append = tokens.append
    i, n = 0, len(text)
    line_start = True  # 自上一个换行以来只有空白或注释
    while i < n:
        c = text[i]
        if c == "\n":
            line_start = True
            i += 1
            continue
        if c in " \t\f\v\r":
            i = _SPACE_RE.match(text, i).end()
            continue
        if c == "/" and text.startswith(("//", "/*"), i):
            j = _line_comment_end(text, i) if text[i + 1] == "/" else _block_comment_end(text, i)
            append((COM, i, j, text[i:j]))
            i = j
            continue
        if c == "#" and line_start and directives:
            j = _directive_end(text, i)
            append((PP, i, j, text[i:j]))
            i = j
            continue
        line_start = False
        if c == '"' or c == "'":
            j = _quoted_end(text, i)
            if j is None and c == "'":
                append((PUNCT, i, i + 1, c))  # 不成对的单引号按普通符号处理
                i += 1
                continue
            if j is None:
                j = _line_end(text, i)
            append((STR if c == '"' else CHR, i, j, text[i:j]))
            i = j
            continue
        if c.isdigit() or (c == "." and i + 1 < n and text[i + 1].isdigit()):
            j = _NUM_RE.match(text, i).end()
            append((NUM, i, j, text[i:j]))
            i = j
            continue
        match = _ID_RE.match(text, i)
        if match is not None:
            j, word = match.end(), match.group()
            if j < n and text[j] == '"' and word in _RAW_PREFIXES:
                k = _raw_string_end(text, j)
                append((STR, i, k, text[i:k]))
                i = k
                continue
            if j < n and text[j] in "\"'" and word in _ENCODING_PREFIXES:
                k = _quoted_end(text, j)
                if k is not None:
                    append((STR if text[j] == '"' else CHR, i, k, text[i:k]))
                    i = k
                    continue
            append((ID, i, j, word))
            i = j
            continue
        for punct in _MULTI_PUNCT:
            if text.startswith(punct, i):
                break
        else:
            punct = c
        append((PUNCT, i, i + len(punct), punct))
        i += len(punct)
    return tokens


def _join_tokens(tokens: Sequence[Token]) -> str:
    """把记号连起来：注释与预处理指令丢掉，记号之间原有的空白或注释压成一个空格。"""
    parts: List[str] = []
    previous_end: Optional[int] = None
    for kind, start, end, text in tokens:
        if kind in _NON_CODE:
            continue
        if previous_end is not None and start > previous_end:
            parts.append(" ")
        parts.append(text)
        previous_end = end
    return "".join(parts)


def _match_braces(tokens: Sequence[Token]) -> Dict[int, int]:
    """代码中 { 与 } 的配对表（双向）。注释、字面量与预处理指令里的括号不是 PUNCT 记号。"""
    pairs: Dict[int, int] = {}
    stack: List[int] = []
    for index, (kind, _start, _end, text) in enumerate(tokens):
        if kind != PUNCT:
            continue
        if text == "{":
            stack.append(index)
        elif text == "}" and stack:
            opened = stack.pop()
            pairs[opened] = index
            pairs[index] = opened
    return pairs


class SourceFile:
    """一侧树中的一个源文件：原文、记号、括号配对与行号。"""

    def __init__(self, rel: str, text: str) -> None:
        self.rel = rel
        self.text = text
        self.tokens = lex(text)
        self.index_at = {token[1]: index for index, token in enumerate(self.tokens)}
        self.braces = _match_braces(self.tokens)
        self._line_starts = [0] + [match.end() for match in _NEWLINE_RE.finditer(text)]

    def line(self, offset: int) -> int:
        return bisect.bisect_right(self._line_starts, offset)

    def token_line(self, index: int) -> int:
        return self.line(self.tokens[index][1])

    def next_code(self, index: int, limit: int) -> int:
        index += 1
        while index < limit and self.tokens[index][0] in _NON_CODE:
            index += 1
        return index

    def brace_close(self, index: int) -> int:
        close = self.braces.get(index)
        if close is None:
            raise ExtractError(f"第 {self.token_line(index)} 行的 {{ 没有配对的 }}")
        return close


# ───────────────────────────── 声明扫描 ─────────────────────────────

_TYPE_KEYS = frozenset(("class", "struct", "union", "enum"))
# 这些词后面的 "(" 不是函数声明符。
_NOT_DECLARATOR = frozenset((
    "alignas", "alignof", "decltype", "sizeof", "noexcept", "explicit", "requires",
    "static_assert", "throw", "__attribute__", "__declspec", "typeof", "__typeof__",
))
_NOT_TYPE_NAME = frozenset(("class", "struct", "union", "enum", "final", "alignas"))
_MACRO_RE = re.compile(r"[A-Z][A-Z0-9_]+")


class Entity:
    """一条声明（类体成员，或清单项匹配起点开始的声明）的扫描结果。"""

    def __init__(self, start: int) -> None:
        self.start = start              # 第一个记号的下标
        self.end = start                # 最后一个记号（";" 或函数体的 "}"）的下标
        self.template = False           # 以 template <...> 开头
        self.first_word: Optional[str] = None  # 模板前缀与属性之后的第一个记号
        self.type_key: Optional[str] = None    # 以 class/struct/union/enum 开头
        self.type_named = False
        self.type_body: Optional[Tuple[int, int]] = None  # 类型体的 { } 下标
        self.after_type_body = False    # 类型体之后、";" 之前还有声明符
        self.function = False           # 出现了函数声明符
        self.body: Optional[Tuple[int, int]] = None       # 函数体的 { } 下标
        self.assigned: Optional[str] = None  # 第一层 "=" 之后的第一个记号（default、delete、0）
        self.head_words: set = set()    # 声明头部第一层的标识符
        self.head_word_count = 0


def _declarator_group(src: SourceFile, index: int, limit: int) -> bool:
    """index 处的 "(" 是否是声明符分组，例如 bool (*f)(int)、T (&a)[4]、int (X::*p)。"""
    tokens = src.tokens
    k = src.next_code(index, limit)
    if k >= limit:
        return False
    if tokens[k][3] in ("*", "&", "^"):
        return True
    scoped = False
    while k < limit:
        if tokens[k][3] == "::":
            scoped = True
            k = src.next_code(k, limit)
            continue
        if tokens[k][0] == ID:
            after = src.next_code(k, limit)
            if after < limit and tokens[after][3] == "::":
                scoped = True
                k = src.next_code(after, limit)
                continue
        break
    return scoped and k < limit and tokens[k][3] == "*"


def scan_entity(src: SourceFile, start: int, limit: int) -> Entity:
    """从 tokens[start] 起扫描一条声明，直到第一层的 ";" 或函数体的 "}"。

    声明头部（第一层 "=" 或 ":" 之前）跟踪模板尖括号，这样 std::function<void()> 中的 "(" 不会被
    当成函数声明符。函数声明符之后第一层出现 ":" 即进入构造函数成员初始化列表，其中紧跟标识符或
    ">" 的 "{" 是成员的花括号初始化，不是函数体。
    """
    tokens = src.tokens
    entity = Entity(start)
    stack: List[str] = []
    head = True
    expect_first = True
    ctor_init = False
    operator_seen = False
    after_equal = False
    prev_kind: Optional[str] = None
    prev_text: Optional[str] = None
    j = start
    while j < limit:
        kind, _start, _end, text = tokens[j]
        if kind in _NON_CODE:
            j += 1
            continue
        if stack:
            if kind == PUNCT:
                if text == "(" or text == "[":
                    stack.append(text)
                elif text == ")" or text == "]":
                    opener = "(" if text == ")" else "["
                    while stack and stack[-1] == "<":
                        stack.pop()
                    if not stack or stack[-1] != opener:
                        raise ExtractError(f"第 {src.token_line(j)} 行的 {text} 没有配对的 {opener}")
                    stack.pop()
                elif text == "<":
                    if stack[-1] == "<":
                        stack.append("<")
                elif text == ">":
                    if stack[-1] == "<":
                        stack.pop()
                elif text == "{":
                    j = src.brace_close(j)
                    text = "}"
                elif text == "}" or text == ";":
                    raise ExtractError(f"第 {src.token_line(j)} 行的 {text} 出现在未闭合的括号内")
            prev_kind, prev_text = kind, text
            j += 1
            continue

        # 以下是声明的第一层记号。
        if expect_first:
            if kind == ID and text == "template":
                entity.template = True
                k = src.next_code(j, limit)
                if k < limit and tokens[k][3] == "<":
                    stack.append("<")
                    prev_kind, prev_text = PUNCT, "<"
                    j = k + 1
                    continue
                j += 1
                continue
            if kind == PUNCT and text == "[":  # 属性 [[...]]
                stack.append("[")
                prev_kind, prev_text = kind, text
                j += 1
                continue
            expect_first = False
            entity.first_word = text
            if kind == ID and text in _TYPE_KEYS:
                entity.type_key = text
        if after_equal and entity.assigned is None:
            entity.assigned = text
        if entity.type_body is not None and text != ";":
            entity.after_type_body = True

        if kind == ID:
            if head:
                entity.head_words.add(text)
                entity.head_word_count += 1
            if (entity.type_key is not None and entity.type_body is None
                    and text not in _NOT_TYPE_NAME):
                entity.type_named = True
            if text == "operator" and head and not entity.function:
                # 运算符名中的 = < > [] () 不是声明结构：跳到参数表的 "("。
                operator_seen = True
                k = src.next_code(j, limit)
                if k < limit and tokens[k][3] == "(":
                    after = src.next_code(k, limit)
                    if after < limit and tokens[after][3] == ")":
                        prev_kind, prev_text = PUNCT, ")"
                        j = after + 1
                        continue
                while k < limit and tokens[k][3] not in ("(", ";", "{", "}"):
                    k = src.next_code(k, limit)
                prev_kind, prev_text = kind, text
                j = k
                continue
        elif kind == PUNCT:
            if text == "(":
                if head and not entity.function and not ctor_init:
                    if operator_seen:
                        entity.function = True
                    elif (prev_kind == ID and prev_text not in _NOT_DECLARATOR
                          and not _MACRO_RE.fullmatch(prev_text)
                          and not _declarator_group(src, j, limit)):
                        entity.function = True
                stack.append("(")
            elif text == "[":
                stack.append("[")
            elif text == "<":
                if head and not operator_seen:
                    stack.append("<")
            elif text == "=":
                head = False
                after_equal = True
            elif text == ":":
                if entity.function:
                    ctor_init = True
                    head = False
                elif entity.type_key is None or entity.type_body is not None:
                    head = False  # 位域
            elif text == "{":
                close = src.brace_close(j)
                if entity.function:
                    if ctor_init and (prev_kind == ID or prev_text == ">"):
                        prev_kind, prev_text = PUNCT, "}"  # 成员的花括号初始化
                        j = close + 1
                        continue
                    entity.body = (j, close)
                    entity.end = close
                    return entity
                if entity.type_key is not None and entity.type_body is None and head:
                    entity.type_body = (j, close)
                head = False
                prev_kind, prev_text = PUNCT, "}"
                j = close + 1
                continue
            elif text == ";":
                entity.end = j
                return entity
            elif text == "}":
                raise ExtractError(f"第 {src.token_line(j)} 行：声明还没有结束就遇到了 }}")
        prev_kind, prev_text = kind, text
        j += 1
    raise ExtractError(f"从第 {src.token_line(start)} 行起直到范围末尾都没有找到函数体或分号")


# ───────────────────────────── 提取 ─────────────────────────────

_ACCESS = frozenset(("public", "protected", "private"))
_SKIP_FIRST = frozenset(("using", "typedef", "static_assert", "friend", "static", "template"))
_SKIP_HEAD = frozenset(("static", "friend", "typedef", "constexpr", "consteval"))
_MODE_LABEL = {
    "body": "函数体",
    "type": "类型整段",
    "default": "= default 声明",
    "delete": "= delete 声明",
}


class Extraction:
    """一侧的提取结果。fn 项用 text（原文），struct 项用 members（(行号, 规范化声明)）。"""

    def __init__(self, mode: str, first_line: int, last_line: int, text: str = "",
                 members: Sequence[Tuple[int, str]] = ()) -> None:
        self.mode = mode
        self.first_line = first_line
        self.last_line = last_line
        self.text = text
        self.members = list(members)

    def describe(self) -> str:
        if self.mode == "members":
            return f"数据成员 {len(self.members)} 条"
        return _MODE_LABEL[self.mode]


def locate(src: SourceFile, regex) -> Tuple[int, int]:
    """返回匹配起点的偏移与记号下标；不是恰好一次匹配或起点不在行首记号上时报错。"""
    matches = list(regex.finditer(src.text))
    if len(matches) != 1:
        where = ""
        if matches:
            lines = [str(src.line(match.start())) for match in matches]
            more = " 等" if len(lines) > 10 else ""
            where = f"（第 {'、'.join(lines[:10])}{more} 行）"
        raise ExtractError(f"定位正则匹配 {len(matches)} 次{where}，应恰好 1 次")
    start = matches[0].start()
    line = src.line(start)
    line_begin = src.text.rfind("\n", 0, start) + 1
    if src.text[line_begin:start].strip():
        raise ExtractError(f"第 {line} 行：匹配起点之前同一行还有其他内容，定位正则应从声明的第一个"
                           "记号写起")
    index = src.index_at.get(start)
    if index is None or src.tokens[index][0] not in (ID, PUNCT):
        raise ExtractError(f"第 {line} 行：匹配起点不是代码记号的开头（落在注释、字符串、字符字面量"
                           "或预处理指令中）")
    return start, index


def extract_fn(src: SourceFile, start: int, index: int) -> Extraction:
    entity = scan_entity(src, index, len(src.tokens))
    if entity.body is not None:
        mode, last = "body", entity.body[1]
    elif entity.type_body is not None and not entity.function:
        mode, last = "type", entity.type_body[1]
    elif entity.function and entity.assigned in ("default", "delete"):
        mode, last = entity.assigned, entity.end
    elif entity.function:
        raise ExtractError(f"第 {src.line(start)} 行：匹配到的是没有函数体的函数声明（不是 = default 或"
                           " = delete），定位正则应指向定义")
    else:
        raise ExtractError(f"第 {src.line(start)} 行：匹配到的既不是函数也不是类型定义")
    end = src.tokens[last][2]
    return Extraction(mode, src.line(start), src.line(end - 1), text=src.text[start:end])


def _is_data_member(entity: Entity) -> bool:
    if (entity.template or entity.first_word in _SKIP_FIRST
            or not entity.head_words.isdisjoint(_SKIP_HEAD) or entity.function):
        return False
    if entity.type_key is not None:
        if entity.type_body is not None:
            # 嵌套类型定义；匿名类型或类型体后带声明符时才是数据成员。
            return not entity.type_named or entity.after_type_body
        # "class Tx;" 是前置声明，"struct timespec ts;" 是数据成员。
        return entity.type_key != "enum" and entity.head_word_count > 2
    return True


def data_members(src: SourceFile, open_index: int, close_index: int) -> List[Tuple[int, str]]:
    """类体第一层的非静态数据成员声明，以及第一层的预处理指令。"""
    tokens = src.tokens
    members: List[Tuple[int, str]] = []
    j = open_index + 1
    while j < close_index:
        kind, start, _end, text = tokens[j]
        if kind == COM or (kind == PUNCT and text == ";"):
            j += 1
            continue
        if kind == PP:
            members.append((src.line(start), _join_tokens(lex(text, directives=False))))
            j += 1
            continue
        if kind == ID and text in _ACCESS:
            k = src.next_code(j, close_index)
            if k < close_index and tokens[k][3] == ":":
                j = k + 1
                continue
        entity = scan_entity(src, j, close_index)
        if _is_data_member(entity):
            members.append((src.line(start), _join_tokens(tokens[j:entity.end + 1])))
        j = entity.end + 1
    return members


def extract_struct(src: SourceFile, start: int, index: int) -> Extraction:
    entity = scan_entity(src, index, len(src.tokens))
    if entity.type_body is None or entity.function:
        raise ExtractError(f"第 {src.line(start)} 行：定位到的不是类或结构体定义")
    open_index, close_index = entity.type_body
    members = data_members(src, open_index, close_index)
    if not members:
        raise ExtractError(f"第 {src.line(start)} 行：类体第一层没有找到非静态数据成员")
    return Extraction("members", src.line(start), src.token_line(close_index), members=members)


# ───────────────────────────── 比较与报告 ─────────────────────────────

_HUNK_RE = re.compile(r"^@@ -(\d+)(,\d+)? \+(\d+)(,\d+)? @@")


class Tree:
    """一侧源码树，按相对路径缓存读入的文件（只读）。"""

    def __init__(self, label: str, root: Path) -> None:
        self.label = label
        self.root = root
        self.read_paths: List[Path] = []
        self._files: Dict[str, object] = {}

    def load(self, rel: str) -> SourceFile:
        cached = self._files.get(rel)
        if cached is None:
            path = self.root / rel
            self.read_paths.append(path)
            try:
                with open(path, "r", encoding="utf-8", newline="") as handle:
                    cached = SourceFile(rel, handle.read())
            except FileNotFoundError:
                cached = "文件不存在"
            except (OSError, UnicodeDecodeError) as exc:
                cached = f"无法读取：{exc}"
            self._files[rel] = cached
        if isinstance(cached, str):
            raise ExtractError(cached)
        return cached


class Result:
    def __init__(self, entry: Entry) -> None:
        self.entry = entry
        self.status = "error"  # same、diff 或 error
        self.errors: List[str] = []
        self.sides: Dict[str, Tuple[str, Extraction]] = {}
        self.diff: List[str] = []
        self.members: List[str] = []  # struct 项改名后比较的数据成员（基线侧）

    @property
    def counted(self) -> bool:
        """是否计入差异总数：允许变更项只报告，清单行格式错误总是计入。"""
        if self.status == "same":
            return False
        return not self.entry.allowed or self.entry.problem is not None


def _text_diff(a: str, b: str, base_rel: str, base_line: int, cand_rel: str,
               cand_line: int) -> List[str]:
    lines: List[str] = []
    for line in difflib.unified_diff(a.split("\n"), b.split("\n"), f"{BASELINE} {base_rel}",
                                     f"{CANDIDATE} {cand_rel}", lineterm=""):
        match = _HUNK_RE.match(line)
        if match:  # 行号换成文件中的绝对行号
            line = "@@ -{}{} +{}{} @@".format(
                int(match.group(1)) + base_line - 1, match.group(2) or "",
                int(match.group(3)) + cand_line - 1, match.group(4) or "")
        lines.append(line)
    if a.split() == b.split():
        lines[2:] = [line[0] + repr(line[1:]) if line[:1] in ("-", "+") else line
                     for line in lines[2:]]
        lines.append("（只有空白或换行不同，差异行用 repr 显示）")
    return lines


def _list_diff(a: Sequence[str], b: Sequence[str], base_rel: str, cand_rel: str) -> List[str]:
    context = max(len(a), len(b))
    return [line for line in difflib.unified_diff(list(a), list(b), f"{BASELINE} {base_rel}",
                                                   f"{CANDIDATE} {cand_rel}", lineterm="",
                                                   n=context)
            if not line.startswith("@@")]


def check_entry(entry: Entry, trees: Sequence[Tree], renamer: Renamer) -> Result:
    result = Result(entry)
    if entry.problem is not None:
        result.errors.append(f"清单格式：{entry.problem}")
        return result
    try:
        regex = re.compile(entry.regex, re.MULTILINE)
    except re.error as exc:
        result.errors.append(f"定位正则无法编译：{exc}")
        return result
    extract = extract_fn if entry.category == "fn" else extract_struct
    for tree, rel in zip(trees, (entry.baseline_file, entry.candidate_file)):
        try:
            src = tree.load(rel)
            start, index = locate(src, regex)
            result.sides[tree.label] = (rel, extract(src, start, index))
        except ExtractError as exc:
            result.errors.append(f"{tree.label} {rel}：{exc}")
    if result.errors:
        return result
    base_rel, base = result.sides[BASELINE]
    cand_rel, cand = result.sides[CANDIDATE]
    if entry.category == "fn":
        a, b = renamer.apply(base.text), renamer.apply(cand.text)
        if a != b:
            result.diff = _text_diff(a, b, base_rel, base.first_line, cand_rel, cand.first_line)
    else:
        a_members = [renamer.apply(text) for _line, text in base.members]
        b_members = [renamer.apply(text) for _line, text in cand.members]
        result.members = a_members
        if a_members != b_members:
            result.diff = _list_diff(a_members, b_members, base_rel, cand_rel)
    result.status = "diff" if result.diff else "same"
    return result


def render_result(result: Result, full: bool) -> List[str]:
    entry = result.entry
    status = {"same": "一致", "diff": "不一致", "error": "错误"}[result.status]
    flag = "；允许变更项，不计入差异总数" if entry.allowed and entry.problem is None else ""
    lines = [f"[{status}] {entry.label}（清单第 {entry.lineno} 行{flag}）"]
    if BASELINE in result.sides and CANDIDATE in result.sides:
        base_rel, base = result.sides[BASELINE]
        cand_rel, cand = result.sides[CANDIDATE]
        kind = base.describe()
        if cand.describe() != kind:
            kind = f"{BASELINE}{kind}，{CANDIDATE}{cand.describe()}"
        lines.append(f"    {BASELINE} {base_rel}:{base.first_line}-{base.last_line}，{CANDIDATE} "
                     f"{cand_rel}:{cand.first_line}-{cand.last_line}，{kind}")
    lines.extend(f"    {error}" for error in result.errors)
    if entry.allowed and result.status != "same":
        lines.append(f"    备注：{entry.note}")
    lines.extend(f"    {line}" for line in result.diff)
    if full and result.status == "same" and entry.category == "struct":
        lines.extend(f"      {member}" for member in result.members)
    return lines


def summary_lines(results: Sequence[Result]) -> Tuple[List[str], int]:
    counts = {"same": 0, "diff": 0, "error": 0}
    allowed = 0
    for result in results:
        if result.status == "same" or result.counted:
            counts[result.status] += 1
        else:
            allowed += 1
    total = counts["diff"] + counts["error"]
    fn_total = sum(1 for result in results if result.entry.category == "fn")
    struct_total = sum(1 for result in results if result.entry.category == "struct")
    modes: Dict[str, int] = {}
    member_total = 0
    extracted = {"fn": 0, "struct": 0}
    for result in results:
        if len(result.sides) != 2:
            continue
        base = result.sides[BASELINE][1]
        extracted[result.entry.category] += 1
        if base.mode == "members":
            member_total += len(base.members)
        else:
            modes[base.mode] = modes.get(base.mode, 0) + 1
    mode_text = "，".join(f"{_MODE_LABEL[mode]} {modes[mode]}" for mode in _MODE_LABEL if mode in modes)
    lines = [
        f"汇总：共 {len(results)} 项（fn {fn_total}，struct {struct_total}）：一致 {counts['same']}，"
        f"不一致 {counts['diff']}，错误 {counts['error']}；允许变更项有差异或错误 {allowed}（不计入）",
        f"提取（两侧都提取成功的项，按基线侧统计）：fn {extracted['fn']} 项（{mode_text or '无'}）；"
        f"struct {extracted['struct']} 项（数据成员共 {member_total} 条）",
        f"差异总数：{total}",
    ]
    return lines, total


def build_report(args: argparse.Namespace, renamer: Renamer, results: Sequence[Result],
                 full: bool) -> Tuple[List[str], int]:
    fn_total = sum(1 for result in results if result.entry.category == "fn")
    lines = [
        "frozen_body_check：冻结函数体与热路径结构体的文本对比（设计 D2；需求 4.1、4.2、4.4、5.1、7.5、20.7）",
        f"{BASELINE}树：{args.baseline_tree}",
        f"{CANDIDATE}树：{args.candidate_tree}",
        f"清单：{args.list}（{len(results)} 项：fn {fn_total}，struct {len(results) - fn_total}）",
        "改名表（清单 #rename 行，按顺序做带词边界的替换，基线与当前两侧都套用）：",
    ]
    lines.extend(f"  {old} → {new}" for _lineno, old, new in renamer.rules)
    lines.append('比较：fn 项逐字比较"声明 + 函数体"（含体内注释）；struct 项比较类体第一层的非静态数据成员'
                 '声明（去掉注释，连续空白压成一个空格），下面列出的是改名后的声明。')
    lines.append(f'备注含"{ALLOWED_CHANGE}"的项照常比较并报告差异，不计入差异总数。')
    section = None
    for result in results:
        if not full and result.status == "same":
            continue
        if full and result.entry.section != section:
            section = result.entry.section
            lines.extend(["", section])
        elif not full:
            lines.append("")
        lines.extend(render_result(result, full))
    summary, total = summary_lines(results)
    lines.append("")
    lines.extend(summary)
    return lines, total


def _resolved(path: Path) -> Path:
    try:
        return path.resolve()
    except OSError:
        return path.absolute()


def parse_args(argv: Optional[Sequence[str]]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--baseline-tree", required=True, type=Path,
                        help="v6.2.0 基线树根目录（只读），例如 build/baseline-v6.2.0")
    parser.add_argument("--candidate-tree", required=True, type=Path,
                        help="当前树根目录（只读），例如 .")
    parser.add_argument("--list", required=True, type=Path,
                        help="冻结清单，例如 tools/disasm_check/frozen_functions.txt")
    parser.add_argument("--out", required=True, type=Path,
                        help="报告文件路径；本脚本只写这一个文件，必要时创建它的父目录")
    return parser.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(errors="backslashreplace")
        except AttributeError:
            pass
    args = parse_args(argv)
    prog = Path(sys.argv[0]).name
    try:
        for label, root in ((BASELINE, args.baseline_tree), (CANDIDATE, args.candidate_tree)):
            if not root.is_dir():
                raise FatalError(f"{label}树 {root} 不是目录")
        if args.out.is_dir():
            raise FatalError(f"--out {args.out} 是目录，应为文件路径")
        rules, entries = parse_list(args.list)
        renamer = Renamer(rules)
        trees = (Tree(BASELINE, args.baseline_tree), Tree(CANDIDATE, args.candidate_tree))
        results = [check_entry(entry, trees, renamer) for entry in entries]
        inputs = {_resolved(args.list)}
        for tree in trees:
            inputs.update(_resolved(path) for path in tree.read_paths)
        if _resolved(args.out) in inputs:
            raise FatalError(f"--out {args.out} 是输入文件，拒绝覆盖")
        report, total = build_report(args, renamer, results, full=True)
        try:
            args.out.parent.mkdir(parents=True, exist_ok=True)
            with open(args.out, "w", encoding="utf-8", newline="\n") as handle:
                handle.write("\n".join(report) + "\n")
        except OSError as exc:
            raise FatalError(f"无法写入 --out {args.out}：{exc}") from exc
    except FatalError as exc:
        print(f"{prog}: 错误：{exc}", file=sys.stderr)
        return 2
    console, _total = build_report(args, renamer, results, full=False)
    print("\n".join(console[:-1]))
    print(f"报告：{args.out}")
    print(console[-1])
    return 0 if total == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
