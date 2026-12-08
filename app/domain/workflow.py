from app.jsoncodec import integer, text


def apply(command, payload, records, policy, context):
    key = text(payload.get("id"), "凭据", 80)
    version = integer(payload.get("edition"), "凭据版本", 1)
    existing = next((row for row in records if row["id"] == key and row.get("kind") in ("fit", "wash")), None)
    if not existing or existing.get("edition") != version:
        raise ValueError("凭据不存在或版本已改变")
    if command == "revoke-reference":
        return {"changes": [{**existing, "withdrawn": True}], "response": {"withdrawn": key, "edition": version}}
    if command != "replace-reference":
        raise ValueError("未知凭据操作")
    part = text(payload.get("part", existing.get("part")), "配件号", 70)
    sentence = text(payload.get("text"), "凭据原文", 1200)
    if part not in sentence and part != existing.get("part"):
        raise ValueError("配件号改变时必须在凭据原文中写明")
    next_version = version + 1
    revised = {**existing, "part": part, "text": sentence, "edition": next_version}
    return {"changes": [revised], "response": {"id": key, "edition": next_version}}
