// 验证前端渲染管线：marked.parse 输出的 HTML 是否符合预期
const marked = require("../frontend/js/lib/marked.min.js");
marked.setOptions({ gfm: true, breaks: true });

const src = [
  "### 三级标题",
  "",
  "这是一段**加粗文字**。",
  "",
  "| 表头一 | 表头二 |",
  "| ------ | ------ |",
  "| 数据1  | 数据2  |",
  "| 数据3  | 数据4  |",
  "",
  "```python",
  'print("Hello, TaskPal!")',
  "```",
  "",
  "- 列表项甲",
  "- 列表项乙",
].join("\n");

const html = marked.parse(src);
const checks = {
  "<h3>": html.includes("<h3>"),
  "<strong>加粗文字</strong>": html.includes("<strong>加粗文字</strong>"),
  "<table>": html.includes("<table>"),
  "<pre><code": html.includes("<pre><code"),
  "<ul>": html.includes("<ul>"),
  "无原始 ** 残留": !html.includes("**"),
  "无原始 | 表格残留": !html.includes("| ------ |"),
};
let ok = true;
for (const [k, v] of Object.entries(checks)) {
  console.log(`${v ? "PASS" : "FAIL"}  ${k}`);
  if (!v) ok = false;
}
console.log("\n--- HTML 输出 ---\n" + html);
process.exit(ok ? 0 : 1);
