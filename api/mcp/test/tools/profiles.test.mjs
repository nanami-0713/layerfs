// The profile table, the generated page and the tool schemas stay equal to the
// call table: every call in exactly one bucket, every schema a valid MCP tool.
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { table } from "@layerfs/node";
import { ToolSchema } from "@modelcontextprotocol/sdk/types.js";
import { bucketOf, check, tools } from "../../src/profiles.js";
import { SIZE, toolsOf } from "../../src/tools.js";
import { document, render, splice } from "../../../scripts/mcp-profiles.mjs";

const nameOf = (spec) => `${spec.family}.${spec.call}`;

test("every call is in exactly one bucket, and admin adds the work bucket", () => {
  assert.deepEqual(check(table), []);
  assert.equal(table.length, 92);
  const buckets = table.map(bucketOf);
  assert.equal(buckets.filter((bucket) => bucket === "work").length, 17);
  assert.equal(buckets.filter((bucket) => bucket === "admin").length, 75);
  assert.ok(buckets.every((bucket) => bucket === "work" || bucket === "admin"));
  // every entry names its own profile (call surface 2.0); the monitoring calls
  // a UI polls (machine.stats, files, log) are `full` rows
  for (const name of ["machine.stats", "machine.files", "machine.log"]) assert.equal(bucketOf(table.find((spec) => nameOf(spec) === name)), "admin", name);
  const work = tools(table, "work").map(nameOf);
  const admin = tools(table, "admin").map(nameOf);
  assert.equal(work.length, 17);
  assert.equal(admin.length, 92);
  for (const name of ["store.verify", "project.verify"]) {
    assert.ok(admin.includes(name) && !work.includes(name));
  }
  for (const name of work) assert.ok(admin.includes(name), `${name} is in work but not admin`);
  assert.ok(!admin.some((name) => name.startsWith("doctor.")), "a doctor call is a tool");
  assert.throws(() => tools(table, "root"), /unknown profile/);
});

test("an entry's own profile decides its bucket, whatever its family", () => {
  // `branch` has work calls, but an entry marked `full` is administration
  const retire = { family: "branch", call: "x", args: [], options: [], form: { profile: "full" } };
  assert.equal(bucketOf(retire), "admin");
  assert.ok(!tools([...table, retire], "work").includes(retire));
  assert.ok(tools([...table, retire], "admin").includes(retire));
  const agent = { family: "store", call: "x", args: [], options: [], form: { profile: "agent" } };
  assert.equal(bucketOf(agent), "work");
  assert.ok(tools([...table, agent], "work").includes(agent));
});

test("every generated tool is a valid MCP tool with the table's arguments and options", () => {
  const generated = toolsOf(table);
  assert.equal(generated.length, table.length);
  assert.equal(new Set(generated.map((tool) => tool.name)).size, table.length);
  for (const [index, tool] of generated.entries()) {
    const spec = table[index];
    assert.equal(tool.name, `${spec.family}_${spec.call}`);
    ToolSchema.parse(tool);
    assert.equal(tool.inputSchema.type, "object");
    assert.equal(tool.inputSchema.additionalProperties, false);
    const properties = Object.keys(tool.inputSchema.properties);
    const visible = spec.options.filter((option) => option.kind !== "function");
    // a migrated call (call surface 2.0) also takes `detail`, and `with` when its entry lists sections
    const sections = Object.keys(spec.form?.with ?? {});
    const globals = spec.form ? ["detail", ...(sections.length > 0 ? ["with"] : [])] : [];
    assert.deepEqual(properties, [...spec.args.map((arg) => arg.name), ...visible.map((option) => option.name), ...globals]);
    if (sections.length > 0) assert.deepEqual(tool.inputSchema.properties.with.items.enum, sections);
    assert.deepEqual(
      tool.inputSchema.required,
      // required positionals, then the options the table marks required
      [...spec.args.filter((arg) => !arg.optional), ...visible.filter((option) => option.required)].map((arg) => arg.name),
    );
    for (const hidden of ["on_progress", "stdout", "stderr", "stream", "signal"]) {
      assert.ok(!properties.includes(hidden), `${tool.name} exposes ${hidden}`);
    }
    for (const [propName, property] of Object.entries(tool.inputSchema.properties)) {
      assert.ok(
        typeof property.description === "string" && property.description.trim().length > 0,
        `${tool.name}.${propName} must have a non-empty description`,
      );
      assert.ok(
        property.type !== undefined || property.oneOf !== undefined,
        `${tool.name}.${propName} must have a typed schema: ${JSON.stringify(property)}`,
      );
    }
    for (const entry of [...spec.args, ...visible]) {
      const property = tool.inputSchema.properties[entry.name];
      assert.equal(property.description, entry.help, `${tool.name}.${entry.name} description matches table help`);
      if (entry.commit_id) {
        assert.equal(property.minLength, 1, `${tool.name}.${entry.name} commit_id requires minLength: 1`);
      }
      if (entry.kind === "size") {
        assert.deepEqual(property.oneOf, [
          { type: "integer", minimum: 0 },
          { type: "string", pattern: SIZE.source },
        ]);
      }
    }
  }

  const byName = new Map(generated.map((tool) => [tool.name, tool]));
  const globPatterns = byName.get("file_glob").inputSchema.properties.patterns;
  assert.equal(globPatterns.type, "array");
  assert.deepEqual(globPatterns.items, { type: "string" });

  const grepPaths = byName.get("file_grep").inputSchema.properties.paths;
  assert.equal(grepPaths.type, "array");
  assert.deepEqual(grepPaths.items, { type: "string" });

  const execEnv = byName.get("workspace_exec").inputSchema.properties.env;
  assert.equal(execEnv.type, "object");
  assert.deepEqual(execEnv.additionalProperties, { type: "string" });

  const applyChanges = byName.get("file_apply").inputSchema.properties.changes;
  assert.equal(applyChanges.oneOf[0].type, "string");
  assert.equal(applyChanges.oneOf[1].type, "array");
  assert.equal(applyChanges.oneOf[1].items.type, "object");
  assert.deepEqual(applyChanges.oneOf[1].items.required, ["op"]);
  assert.equal(applyChanges.oneOf[1].items.additionalProperties, false);

  const mergeUnits = byName.get("branch_merge").inputSchema.properties.units;
  assert.equal(mergeUnits.type, "array");
  assert.equal(mergeUnits.items.oneOf[0].type, "string");
  assert.equal(mergeUnits.items.oneOf[1].type, "object");
  assert.deepEqual(mergeUnits.items.oneOf[1].required, ["name", "patterns"]);
  assert.equal(mergeUnits.items.oneOf[1].additionalProperties, false);
});

test("the page's generated profile table is what the table and buckets give", () => {
  const current = readFileSync(document, "utf8");
  const { block, problems } = render(table);
  assert.deepEqual(problems, []);
  assert.equal(splice(current, block), current, "run node api/scripts/mcp-profiles.mjs");
});

test("a call with no bucket is a problem, not a silent admin tool", () => {
  const future = { family: "future", call: "x", args: [], options: [], help: "" };
  assert.match(check([...table, future]).join("\n"), /future\.x: no profile bucket/);
  assert.throws(() => tools([...table, future], "admin"), /future\.x: no profile bucket/);
  assert.equal(bucketOf(future), null);
});
