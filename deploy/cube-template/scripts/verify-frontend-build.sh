#!/bin/sh
set -eu

project=$(mktemp -d)
trap 'rm -rf "$project"' EXIT
cp -R /tmp/build-project "$project/application"
cd "$project/application"
deno install --cached-only --frozen
deno task check
deno check --cached-only src/components/ui/*.tsx skills/shadcn/examples/*.tsx
deno task build
test -s dist/index.html

# 在一次性验收目录内检查所有模块的浏览器构建，正式应用仍然按需导入。
cat >> src/main.tsx <<'EOF'

Object.assign(globalThis, {
  components: import.meta.glob("./components/ui/*.tsx", { eager: true }),
  examples: import.meta.glob("../skills/shadcn/examples/*.tsx", { eager: true }),
})
EOF
deno task build
test -s dist/index.html
