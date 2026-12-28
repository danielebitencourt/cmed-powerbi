#!/usr/bin/env bash
# Abre uma issue com o conteúdo de um arquivo. Se já houver uma aberta com o
# mesmo título, comenta nela só quando o texto mudou. Uso: abrir_issue.sh TITULO ARQUIVO
set -euo pipefail
titulo="$1"; arquivo="$2"
[ -s "$arquivo" ] || { echo "Sem alertas."; exit 0; }
num=$(gh issue list --state open --limit 200 --json number,title \
      --jq "map(select(.title == \"$titulo\"))[0].number // empty")
if [ -z "$num" ]; then
  gh issue create --title "$titulo" --body-file "$arquivo"
else
  ultimo=$(gh issue view "$num" --json body,comments --jq '(.comments[-1].body // .body)')
  [ "$ultimo" = "$(cat "$arquivo")" ] || gh issue comment "$num" --body-file "$arquivo"
fi
