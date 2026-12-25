# notion-utils

Notion のデータベースを読み書きする小さなスクリプトです。

- `notion-dump.py`: データベースの内容を JSON で標準出力に出す
- `notion-import.py`: Excel ファイル（`.xlsx`）の行をデータベースに追加・更新する

## 準備

```sh
pip install -r requirements.txt
export NOTION_TOKEN=...    # Notion のインテグレーションのトークン
```

`notion-client` は 2.6 で `databases.query` が無くなったため、2.6 未満を使います。

## 使い方

```sh
python notion-dump.py -D <データベースID>       # Notion API の応答をそのまま出す
python notion-dump.py -D <データベースID> -S    # 列名と値だけに簡略化する
python notion-import.py -D <データベースID> -F data.xlsx -M map.yaml
```

`-M` のファイルでは、Excel の列とデータベースの列の対応を書きます。

```yaml
map:
  氏名: {column: Name}     # Excel の列名: {column: データベースの列名}
assign:
  Status: 未確認           # 全行に同じ値を入れる列
primary: [Name]            # 既存のページを探すときに使う列
```

`primary` の列（title・number・select 型）の値がすべて一致するページがあれば更新し、無ければ追加します。

## 制限

- `notion-dump.py` が出すのは最初の 100 件までです
- `notion-import.py` が書き込めるのは title・number・rich_text・select 型の列だけです
- `-M` を使うときは `primary` を必ず書いてください。書かないと検索条件が空になり、無関係なページを更新するおそれがあります。`primary` の列が空の行も同じです
