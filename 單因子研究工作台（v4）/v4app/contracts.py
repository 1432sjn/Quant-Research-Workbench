from pydantic import BaseModel, ConfigDict, Field


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Requirement(StrictModel):
    field: str
    dtype: str
    unit: str
    frequency: str
    adjustment: str


class Parameter(StrictModel):
    name: str
    value: float


class FactorSpec(StrictModel):
    name: str = Field(min_length=1,max_length=100)
    description: str
    formula: str
    requirements: list[Requirement] = Field(min_length=1,max_length=12)
    parameters: list[Parameter]
    history_bars: int = Field(ge=1,le=1000)
    missing_policy: str
    outlier_policy: str
    output: str


class DraftReply(StrictModel):
    message: str
    spec: FactorSpec | None


class CodeReply(StrictModel):
    explanation: str
    code: str


DEFAULT_EVALUATION = {
    "version":"v4-evaluator-2", "horizons":[5,10,20,40],
    "entry":"next_session_open", "exit":"signal_plus_h_close",
    "return":"ex_date_close_reinvested_total_return", "partition":"train",
    "min_cross_section":20, "rank_method":"average", "std_ddof":1,
    "rank_precision_decimals":12,
    "ir_annualized":False, "t_stat":"HAC_Bartlett_h_minus_1_market_calendar",
    "winsorize":False, "neutralize":False, "missing":"exclude_with_reason",
    "membership":"signal_date", "factor_access":"as_of_signal_date",
}
