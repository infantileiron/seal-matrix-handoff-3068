import re
import unicodedata

from app.jsoncodec import digest


def model_mentions(message, policy, rows):
    normalized = unicodedata.normalize("NFKC", message).casefold()
    direct = {token.upper() for token in re.findall(r"(?<![a-z0-9])c[0-9]+(?![a-z0-9])", normalized)}
    aliases = {value for alias, value in policy["aliases"].items() if alias.casefold() in normalized}
    return direct | (aliases & {row["model"] for row in rows})


def authorized_records(records, policy, role):
    scopes = policy["scopes"].get(role, [])
    result = []
    for row in records:
        values = [row.get(field) for field in ("model", "part", "text")]
        if (row.get("scope") in scopes and row.get("kind") in {"fit", "wash"}
                and all(isinstance(value, str) and value.strip() for value in values)
                and type(row.get("edition")) is int and row["edition"] > 0):
            result.append(row)
    return result


def search_token(model, rows, context):
    proof = [[row["id"], row["edition"], row["part"], row["text"]]
             for row in sorted(rows, key=lambda row: row["id"]) if row["model"] == model]
    return digest([model, context.get("actor"), context.get("role"), context.get("revision"), proof])


def cite(row):
    return {"id": row["id"], "kind": row["kind"], "edition": row["edition"], "quote": row["text"]}
