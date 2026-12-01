"""Anti-match (veto) rules: SQL-ish boolean expressions over records `a` and `b`.

    a.pan IS NOT NULL AND b.pan IS NOT NULL AND a.pan <> b.pan
    abs(year(a.dob) - year(b.dob)) > 2

Translated to Python and evaluated through a whitelisted AST (no attribute access beyond
a./b. fields, no calls except the functions below). A rule that errors (e.g. NULL arithmetic)
is treated as not firing.
"""
from __future__ import annotations

import ast
import re
from types import SimpleNamespace

_ALLOWED = (ast.Expression, ast.BoolOp, ast.And, ast.Or, ast.UnaryOp, ast.Not, ast.USub, ast.Compare, ast.Eq,
            ast.NotEq, ast.Lt, ast.LtE, ast.Gt, ast.GtE, ast.Is, ast.IsNot, ast.BinOp, ast.Add, ast.Sub, ast.Mult,
            ast.Div, ast.Constant, ast.Name, ast.Load, ast.Attribute, ast.Call, ast.In, ast.NotIn, ast.Tuple,
            ast.List)


def _year(v):
    return int(str(v)[:4])


def _month(v):
    return int(str(v)[5:7])


def _day(v):
    return int(str(v)[8:10])


def _length(v):
    return len(v)


_FUNCS = {"abs": abs, "year": _year, "month": _month, "day": _day, "length": _length, "upper": str.upper,
          "lower": str.lower}


def translate(expr: str) -> str:
    s = re.sub(r"\bIS\s+NOT\s+NULL\b", " is not None", expr, flags=re.I)
    s = re.sub(r"\bIS\s+NULL\b", " is None", s, flags=re.I)
    s = s.replace("<>", "!=")
    s = re.sub(r"(?<![<>!=])=(?!=)", "==", s)
    s = re.sub(r"\bAND\b", " and ", s, flags=re.I)
    s = re.sub(r"\bOR\b", " or ", s, flags=re.I)
    s = re.sub(r"\bNOT\b", " not ", s, flags=re.I)
    return re.sub(r"'", "'", s)


def compile_rule(expr: str):
    tree = ast.parse(translate(expr), mode="eval")
    for node in ast.walk(tree):
        if not isinstance(node, _ALLOWED):
            raise ValueError(f"disallowed syntax in anti-rule: {type(node).__name__}")
        if isinstance(node, ast.Call) and not (isinstance(node.func, ast.Name) and node.func.id in _FUNCS):
            raise ValueError("disallowed function in anti-rule")
        if isinstance(node, ast.Attribute) and not (
                isinstance(node.value, ast.Name) and node.value.id in ("a", "b") and not node.attr.startswith("_")):
            raise ValueError("only a.<attr> / b.<attr> are allowed")
    code = compile(tree, "<anti-rule>", "eval")

    def fire(a: dict, b: dict) -> bool:
        env = {"a": SimpleNamespace(**a), "b": SimpleNamespace(**b), **_FUNCS}
        try:
            return bool(eval(code, {"__builtins__": {}}, env))  # noqa: S307 – AST whitelisted above
        except (TypeError, ValueError, AttributeError):
            return False

    return fire
