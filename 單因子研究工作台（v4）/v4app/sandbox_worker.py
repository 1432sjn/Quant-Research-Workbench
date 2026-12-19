"""Runs inside the networkless container. Only one as-of window arrives at a time."""
import ast
import builtins
import json
import math
import statistics
import sys

ALLOWED_MODULES = {"math", "statistics"}
FORBIDDEN = {"eval","exec","compile","open","input","globals","locals","vars","getattr","setattr","delattr","__import__","breakpoint","help","dir"}


def validate_code(code):
    if not isinstance(code,str) or len(code)>40000:
        raise ValueError("因子程式過大或格式錯誤")
    tree=ast.parse(code)
    functions=[n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=="compute"]
    if len(functions)!=1 or [a.arg for a in functions[0].args.args]!=["history","parameters"]:
        raise ValueError("必須定義 compute(history, parameters)")
    for node in ast.walk(tree):
        if isinstance(node,ast.Import) and any(n.name not in ALLOWED_MODULES for n in node.names):
            raise ValueError("因子只能匯入 math 或 statistics")
        if isinstance(node,ast.ImportFrom) and (node.module not in ALLOWED_MODULES or node.level):
            raise ValueError("不允許此匯入")
        if isinstance(node,ast.Name) and (node.id in FORBIDDEN or node.id.startswith("__")):
            raise ValueError("不允許此 Python 操作")
        if isinstance(node,ast.Attribute) and node.attr.startswith("_"):
            raise ValueError("不可存取私有屬性")
    return tree


def safe_import(name,*args,**kwargs):
    if name not in ALLOWED_MODULES:
        raise ImportError(name)
    return {"math":math,"statistics":statistics}[name]


def main():
    setup=json.loads(sys.stdin.readline())
    code=setup["code"]
    validate_code(code)
    permitted={n:getattr(builtins,n) for n in ("abs","all","any","bool","dict","enumerate","float","int","isinstance","len","list","max","min","range","reversed","round","set","sorted","str","sum","tuple","zip","Exception","ValueError","TypeError","ZeroDivisionError")}
    permitted["__import__"]=safe_import
    scope={"__builtins__":permitted,"math":math,"statistics":statistics}
    exec(compile(code,"factor.py","exec"),scope)
    print('{"ready":true}',flush=True)
    for line in sys.stdin:
        try:
            payload=json.loads(line)
            result=scope["compute"](payload["history"],payload["parameters"])
            if not isinstance(result,dict) or set(result)-set(payload["history"]):
                raise ValueError("輸出必須是提供的證券 ID 對應數值字典")
            clean={}
            for sid in payload["history"]:
                value=result.get(sid)
                if value is not None and (isinstance(value,bool) or not isinstance(value,(float,int)) or not math.isfinite(value)):
                    raise ValueError("因子值必須是有限數值或 None")
                clean[sid]=value
            print(json.dumps({"values":clean},allow_nan=False),flush=True)
        except Exception as e:
            print(json.dumps({"error":str(e)[:300]}),flush=True)


if __name__=="__main__":
    main()
