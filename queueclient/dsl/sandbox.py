"""Evaluate a restricted Python configuration script."""

from __future__ import annotations

import ast
import math

from queueclient.constants import (
    MAX_DSL_CHARS,
    MAX_DSL_INT,
    MAX_DSL_NODES,
    MAX_DSL_STRING,
)
from queueclient.errors import DslError, ValidationError

_ALLOWED = {
    ast.Module,
    ast.Expression,
    ast.Expr,
    ast.Call,
    ast.Constant,
    ast.Name,
    ast.Load,
    ast.Store,
    ast.keyword,
    ast.List,
    ast.Tuple,
    ast.Dict,
    ast.Set,
    ast.BinOp,
    ast.UnaryOp,
    ast.BoolOp,
    ast.Compare,
    ast.IfExp,
    ast.Add,
    ast.Sub,
    ast.Mult,
    ast.Div,
    ast.FloorDiv,
    ast.Mod,
    ast.Pow,
    ast.UAdd,
    ast.USub,
    ast.Not,
    ast.And,
    ast.Or,
    ast.Eq,
    ast.NotEq,
    ast.Lt,
    ast.LtE,
    ast.Gt,
    ast.GtE,
    ast.In,
    ast.NotIn,
    ast.Is,
    ast.IsNot,
    ast.Assign,
}


def validate_tree(tree: ast.AST) -> None:
    """Reject syntax that could escape the configuration language."""
    count = 0
    for node in ast.walk(tree):
        count += 1
        if count > MAX_DSL_NODES:
            raise DslError("configuration script is too large")
        if type(node) not in _ALLOWED:
            raise DslError(f"unsupported syntax: {type(node).__name__}")
        if isinstance(node, ast.Name) and node.id.startswith("_"):
            raise DslError("names starting with an underscore are not available")
        if isinstance(node, ast.Assign):
            if len(node.targets) != 1 or not isinstance(node.targets[0], ast.Name):
                raise DslError("assignment target must be a single name")
        if isinstance(node, ast.Call) and not isinstance(node.func, ast.Name):
            raise DslError("only direct function calls are available")
        if isinstance(node, ast.Constant):
            _check_constant(node.value)
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Pow):
            if not isinstance(node.right, ast.Constant) or isinstance(node.right.value, bool):
                raise DslError("exponent must be a small integer literal")
            if not isinstance(node.right.value, int) or abs(node.right.value) > 12:
                raise DslError("exponent is too large")
    if count > MAX_DSL_NODES:
        raise DslError("configuration script is too large")


def _check_constant(value: object) -> None:
    if value is None or isinstance(value, bool):
        return
    if isinstance(value, str):
        if len(value) > MAX_DSL_STRING:
            raise DslError("string literal is too long")
        return
    if isinstance(value, int):
        if abs(value) > MAX_DSL_INT:
            raise DslError("integer literal is too large")
        return
    if isinstance(value, float):
        if not math.isfinite(value):
            raise DslError("non-finite numbers are not available")
        return
    raise DslError("unsupported literal")


def restricted_exec(source: str, namespace: dict[str, object]) -> dict[str, object]:
    """Execute `source` with `namespace` and a small set of builtins."""
    if not isinstance(source, str):
        raise DslError("configuration script must be text")
    if len(source) > MAX_DSL_CHARS:
        raise DslError("configuration script is too large")
    try:
        tree = ast.parse(source, filename="<queue-dsl>", mode="exec")
    except SyntaxError as exc:
        raise DslError(f"syntax error at line {exc.lineno or 1}") from None
    validate_tree(tree)
    safe_builtins = {
        "abs": abs,
        "min": min,
        "max": max,
        "round": round,
        "int": int,
        "str": str,
        "float": float,
        "bool": bool,
        "len": len,
        "sum": sum,
        "sorted": sorted,
    }
    globals_dict = {"__builtins__": safe_builtins}
    globals_dict.update(namespace)
    try:
        exec(compile(tree, "<queue-dsl>", "exec"), globals_dict, globals_dict)
    except (DslError, ValidationError):
        raise
    except NameError as exc:
        raise DslError(f"unknown name: {exc.name}") from None
    except Exception:
        raise DslError("configuration script failed") from None
    return globals_dict


def restricted_eval(expression: str, namespace: dict[str, object]) -> object:
    """Evaluate one expression with the same restrictions as a script."""
    if not isinstance(expression, str):
        raise DslError("expression must be text")
    if len(expression) > MAX_DSL_CHARS:
        raise DslError("expression is too large")
    try:
        tree = ast.parse(expression, filename="<queue-dsl>", mode="eval")
    except SyntaxError as exc:
        raise DslError(f"syntax error at line {exc.lineno or 1}") from None
    validate_tree(tree)
    safe_builtins = {"abs": abs, "min": min, "max": max, "int": int, "float": float}
    globals_dict = {"__builtins__": safe_builtins}
    globals_dict.update(namespace)
    try:
        return eval(compile(tree, "<queue-dsl>", "eval"), globals_dict, globals_dict)
    except (DslError, ValidationError):
        raise
    except NameError as exc:
        raise DslError(f"unknown name: {exc.name}") from None
    except Exception:
        raise DslError("expression failed") from None
