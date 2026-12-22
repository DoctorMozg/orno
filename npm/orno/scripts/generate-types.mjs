import { copyFileSync, readFileSync, writeFileSync } from "node:fs";
import ts from "typescript";

const project = new URL("../../../", import.meta.url);
const declarations = readFileSync(new URL("crates/orno-cli/src/orno.d.ts", project), "utf8");
const source = ts.createSourceFile("orno.d.ts", declarations, ts.ScriptTarget.Latest, true);
const typeDeclaration = (node) => ts.isInterfaceDeclaration(node) || ts.isTypeAliasDeclaration(node);
const types = source.statements.filter(typeDeclaration);
const builtinModule = source.statements.find((node) =>
  ts.isModuleDeclaration(node) && node.name.text === "orno");
const secretRef = builtinModule?.body?.statements?.find((node) =>
  ts.isInterfaceDeclaration(node) && node.name.text === "SecretRef");

if (!secretRef || !types.some((node) => node.name.text === "PlanSpec")) {
  throw new Error("Orno pipeline declarations are missing required types");
}

const exports = [secretRef, ...types].map((node) => {
  const docs = ts.getJSDocCommentsAndTags(node).filter(ts.isJSDoc).map((doc) => doc.getText(source));
  const declaration = node.getText(source).replaceAll('import("orno").SecretRef', "SecretRef");
  return [...docs, declaration.startsWith("export ") ? declaration : "export " + declaration].join("\n");
});
const output = ["// Generated from crates/orno-cli/src/orno.d.ts.", ...exports];
writeFileSync(new URL("../src/pipeline-types.ts", import.meta.url), output.join("\n") + "\n");
copyFileSync(new URL("LICENSE", project), new URL("../LICENSE", import.meta.url));
