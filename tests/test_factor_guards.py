import pytest
from v4app.agents import validate_factor_contract
from v4app.sandbox import trial
from test_integrity import SPEC


def test_requirement_cannot_embed_prose_in_machine_unit():
    validate_factor_contract(SPEC)
    bad={**SPEC,'requirements':[{**SPEC['requirements'][0],'unit':'TWD/share；必須確認'}]}
    with pytest.raises(ValueError,match='unit 必須為'):
        validate_factor_contract(bad)


def test_all_none_code_cannot_pass_contract_probe(monkeypatch):
    class Worker:
        def __init__(self,*args):pass
        def __enter__(self):return self
        def __exit__(self,*args):pass
        def compute(self,history,parameters):return {s:None for s in history}
    monkeypatch.setattr('v4app.sandbox.Sandbox',Worker)
    with pytest.raises(ValueError,match='全部回傳 None'):
        trial('unused',SPEC)


def test_zero_is_valid_probe_output(monkeypatch):
    class Worker:
        def __init__(self,*args):pass
        def __enter__(self):return self
        def __exit__(self,*args):pass
        def compute(self,history,parameters):return {s:0. for s in history}
    monkeypatch.setattr('v4app.sandbox.Sandbox',Worker)
    assert trial('unused',SPEC)['valid_output_probe']
