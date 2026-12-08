PROFILE = {
    "title": "返盒社·周转餐盒密封件问答",
    "summary": "周转餐盒维修台按现行配件表和清洗交接页回答型号兼容问题，并将每个事实对到原始凭据。",
    "object": "周转餐盒型号、密封圈配件凭据与站点清洗交接页",
    "outcome": "通过型号和配件号联合核对的带证据装配与交接答复",
    "workflow": ["从二维码或口头名称解析型号", "追问清洗交接时复核上轮配件号",
                 "按站点切换凭据访问范围", "换版后拒绝旧会话继承"],
}
RECORDS = [
    {"id": "SE-C12", "kind": "fit", "model": "C12", "part": "SEAL-S", "edition": 1,
     "text": "C12 餐盒使用窄沿 S 型密封圈。", "scope": "public"},
    {"id": "SE-C20", "kind": "fit", "model": "C20", "part": "SEAL-W", "edition": 1,
     "text": "C20 餐盒使用宽沿 W 型密封圈。", "scope": "public"},
    {"id": "SE-S-WASH", "kind": "wash", "model": "C12", "part": "SEAL-S", "edition": 3,
     "text": "东门站将 S 型圈放入 S 篮，交接时登记篮号。", "scope": "station"},
    {"id": "SE-W-WASH", "kind": "wash", "model": "C20", "part": "SEAL-W", "edition": 1,
     "text": "W 型圈与盒体分袋交回；签收时先清点密封圈。", "scope": "public"},
]
POLICY = {"aliases": {"窄沿盒": "C12", "双份宽沿": "C20"},
          "scopes": {"viewer": ["public"], "editor": ["public", "station"], "publisher": ["public", "station"]}}
OTHER_POLICY = {**POLICY, "aliases": {**POLICY["aliases"], "旧款方盒": "C12"}}
DEMOS = [
    ({"text": "窄沿盒装哪个密封圈"}, "SE-C12"),
    ({"text": "C20 怎么清洗交接"}, "SE-C20"),
    ({"text": "C12 怎么清洗交接"}, None),
    ({"text": "C12 C20 使用这个密封圈吗"}, None),
]
COMMANDS = {"replace-reference": "按凭据版本更新密封件或交接说明",
            "revoke-reference": "撤回当前凭据，废弃既有追问快照"}
