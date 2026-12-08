from app.jsoncodec import text

from .evidence import authorized_records, cite, model_mentions, search_token


def evaluate(query, records, policy, context):
    message = text(query.get("text"), "维修问题", 600)
    rows = authorized_records(records, policy, context.get("role", "viewer"))
    options = model_mentions(message, policy, rows)
    if len(options) > 1:
        return {"items": [], "status": "choose_model", "choices": sorted(options)}
    model = next(iter(options), None)
    if model is None and "continue" in query:
        previous = query["continue"]
        if not isinstance(previous, dict):
            raise ValueError("会话凭据须为对象")
        model = text(previous.get("model"), "会话型号", 40)
        if search_token(model, rows, context) != previous.get("snapshot"):
            return {"items": [], "status": "restart_conversation"}
    if model is None:
        return {"items": [], "status": "model_required"}
    matches = [row for row in rows if row["model"] == model and row["kind"] == "fit"]
    if len(matches) != 1:
        return {"items": [], "status": "insufficient_evidence"}
    fit = matches[0]
    evidence = [fit]
    if any(term in message for term in ("洗", "签收", "交接", "clearance")):
        instructions = [row for row in rows
                        if row["model"] == model and row["part"] == fit["part"] and row["kind"] == "wash"]
        if len(instructions) != 1:
            return {"items": [], "status": "insufficient_evidence"}
        evidence.extend(instructions)
    citations = [cite(row) for row in evidence]
    return {"items": citations, "status": "supported", "part": fit["part"],
            "answer": " ".join(row["quote"] for row in citations),
            "continue": {"model": model, "snapshot": search_token(model, rows, context)}}
