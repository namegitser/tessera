"""Presidio recognisers for Tessera's sensitive data (P13 §4; blueprint §9.9.3).

Pattern recognisers with base scores and CONTEXT words: a 10–12 digit number alone scores 0.3
(below the 0.5 threshold), so "quantity 123456789012 shares" passes, while "a/c 123456789012"
is boosted over the threshold by the context word. Investor names come from a deny-list (the
fund knows its investor register). Book ids are flagged here and judged against the user's
entitlements in the output guard. Uses spaCy's small English model for Presidio's NER (PERSON,
EMAIL...); the large model is 40x bigger for little gain on short answers.
"""

from functools import cache

from presidio_analyzer import AnalyzerEngine, Pattern, PatternRecognizer
from presidio_analyzer.context_aware_enhancers import LemmaContextAwareEnhancer
from presidio_analyzer.nlp_engine import NlpEngineProvider

INVESTOR_REGISTER = [
    "Northbridge Pension Trust",
    "Avery Family Office",
    "Kestrel Endowment",
]  # fictional
ENTITIES = [
    "INVESTOR_ID",
    "ACCOUNT_NUMBER",
    "FUND_ID",
    "INVESTOR_NAME",
    "EMAIL_ADDRESS",
    "PHONE_NUMBER",
    "PERSON",
    "IBAN_CODE",
    "CREDIT_CARD",
]


def custom() -> list[PatternRecognizer]:
    return [
        PatternRecognizer(
            supported_entity="INVESTOR_ID",
            context=["investor", "subscriber", "holder"],
            patterns=[Pattern(name="investor_id", regex=r"\bINV-\d{6}\b", score=0.85)],
        ),
        PatternRecognizer(
            supported_entity="ACCOUNT_NUMBER",
            context=["account", "a/c", "acct", "iban"],
            patterns=[
                Pattern(name="pb_account", regex=r"\b\d{10,12}\b", score=0.3),
                # spaCy splits "a/c" into three tokens, so it cannot be a context
                # word: an explicit prefix pattern instead
                Pattern(name="ac_prefix", regex=r"(?i)(?<=a/c )\d{10,12}\b", score=0.7),
                Pattern(name="ac_colon", regex=r"(?i)(?<=a/c: )\d{10,12}\b", score=0.7),
            ],
        ),
        PatternRecognizer(
            supported_entity="FUND_ID",
            patterns=[Pattern(name="book_id", regex=r"\bTSR-[A-Z]{4}\b", score=0.9)],
        ),
        PatternRecognizer(supported_entity="INVESTOR_NAME", deny_list=INVESTOR_REGISTER),
    ]


@cache
def analyzer() -> AnalyzerEngine:
    nlp = NlpEngineProvider(
        nlp_configuration={
            "nlp_engine_name": "spacy",
            "models": [{"lang_code": "en", "model_name": "en_core_web_sm"}],
        }
    ).create_engine()
    engine = AnalyzerEngine(
        nlp_engine=nlp,
        supported_languages=["en"],
        context_aware_enhancer=LemmaContextAwareEnhancer(
            context_similarity_factor=0.35, min_score_with_context_similarity=0.5
        ),
    )
    for r in custom():
        engine.registry.add_recognizer(r)
    return engine
