// M4: bytes and whole numbers are lossless across the MCP boundary.
// bytes: base64 in, Buffer in the library, base64 out; the binary file is
// exported and compared byte for byte (file.read itself is text-only in the
// 2.0 call table and refuses binary with `Binary`, which this test asserts).
// integers: the exact wrapper at the ±(2^53-1) boundary, and a decimal string
// argument kept as BigInt; a non-safe JSON number is refused, never rounded.
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { table } from "@layerfs/node";
import { call, connect, value, workspace } from "../helpers.mjs";
import { InvalidArguments, encodeResult, readArguments } from "../../src/values.js";

const BINARY = Buffer.from([0x00, 0x01, 0x02, 0xff, 0xfe, 0x80, 0x7f]);

test("a binary file round-trips byte for byte through file_write and export", async () => {
  const box = workspace("values", { "seed.txt": "seed\n" });
  const server = await connect({ root: box.root, profile: "admin", extra: ["--export-root", box.root] });
  try {
    const run = async (name, args) => value((await call(server.client, name, args)).result);
    await run("store_create", { name: "shop" });
    await run("project_init", { project: "shop/api", folder: box.source });
    await run("branch_fork", { project: "shop/api", name: "feat", from: "main" });

    const write = await run("file_write", {
      project: "shop/api",
      branch: "feat",
      path: "/bin.dat",
      content: { base64: BINARY.toString("base64") },
      message: "binary",
    });
    assert.equal(typeof write.commit, "string");
    assert.equal(write.unchanged, undefined);

    const stat = await run("file_stat", { project: "shop/api", branch: "feat", path: "/bin.dat" });
    assert.equal(stat.size, BINARY.length);

    // file.read answers text only: a binary file says so and its size, never mojibake
    const binary = await run("file_read", { project: "shop/api", branch: "feat", path: "/bin.dat" });
    assert.deepEqual([binary.binary, binary.size, binary.text], [true, BINARY.length, undefined]);

    // the bytes themselves come back out through export, byte for byte
    const exported = await call(server.client, "project_export", {
      project: "shop/api",
      destination: box.out,
      branch: "feat",
    });
    assert.equal(value(exported.result).file_count, 2);
    assert.deepEqual(readFileSync(join(box.out, "bin.dat")), BINARY);

    // and a UTF-8 Buffer is still read back as text
    await run("file_write", {
      project: "shop/api",
      branch: "feat",
      path: "/utf8.txt",
      content: { base64: Buffer.from("héllo\n", "utf8").toString("base64") },
    });
    const text = await run("file_read", { project: "shop/api", branch: "feat", path: "/utf8.txt" });
    assert.equal(text.text, "héllo\n");

    await assert.rejects(
      call(server.client, "file_write", {
        project: "shop/api",
        branch: "feat",
        path: "/bad.bin",
        content: { base64: "not base64!" },
      }),
      (error) => error.code === -32602 && /not base64/.test(error.message),
    );
  } finally {
    await server.close();
    box.remove();
  }
});

test("a whole number beyond ±(2^53-1) is a typed exact string, never a rounded number", () => {
  const max = 9223372036854775807n;
  const min = -9223372036854775808n;
  assert.deepEqual(encodeResult({ max, min, nested: [max] }), {
    max: { $layerfs: "int", value: "9223372036854775807" },
    min: { $layerfs: "int", value: "-9223372036854775808" },
    nested: [{ $layerfs: "int", value: "9223372036854775807" }],
  });
  // and the text survives a JSON round trip without a double in between
  const text = JSON.stringify(encodeResult({ max }));
  assert.equal(JSON.parse(text).max.value, "9223372036854775807");

  assert.deepEqual(encodeResult({ bytes: Buffer.from([0, 0xff]), list: [Buffer.from([1, 2])] }), {
    bytes: { base64: "AP8=" },
    list: [{ base64: "AQI=" }],
  });

  const spec = table.find((entry) => entry.family === "file" && entry.call === "read");
  const read = readArguments(spec, { project: "shop/api", branch: "feat", path: "/x", line: "9223372036854775807" });
  assert.equal(read.options.line, 9223372036854775807n);
  const safe = readArguments(spec, { project: "shop/api", branch: "feat", path: "/x", line: 3 });
  assert.equal(safe.options.line, 3);
  assert.throws(
    () => readArguments(spec, { project: "shop/api", branch: "feat", path: "/x", line: 9223372036854775807 }),
    InvalidArguments,
  );
});

test("a decimal string reaches a real call and a non-safe JSON number is refused", async () => {
  const box = workspace("ints", { "lines.txt": "one\ntwo\nthree\n" });
  const server = await connect({ root: box.root, profile: "admin" });
  try {
    const run = async (name, args) => value((await call(server.client, name, args)).result);
    await run("store_create", { name: "shop" });
    await run("project_init", { project: "shop/api", folder: box.source });
    const read = await run("file_read", {
      project: "shop/api",
      branch: "main",
      path: "/lines.txt",
      line: "2",
      limit: "1",
    });
    assert.equal(read.text, "two\n");

    await assert.rejects(
      call(server.client, "project_list", { limit: 9223372036854775807 }),
      (error) => error.code === -32602 && /safe integer/.test(error.message),
    );
  } finally {
    await server.close();
    box.remove();
  }
});

test("readArguments validates required options, size grammar, commit_id, json_shape, and with sections", () => {
  const find = (family, call) => table.find((entry) => entry.family === family && entry.call === call);

  // Required options
  const edit = find("file", "edit");
  assert.throws(
    () => readArguments(edit, { project: "shop/api", branch: "feat", path: "/a", new_string: "b" }),
    (error) => error instanceof InvalidArguments && /required option "old_string"/.test(error.message),
  );
  assert.throws(
    () => readArguments(edit, { project: "shop/api", branch: "feat", path: "/a", old_string: "a" }),
    (error) => error instanceof InvalidArguments && /required option "new_string"/.test(error.message),
  );

  // Size grammar (matches Rust dispatch::guard::arguments::size)
  const createMachine = find("machine", "create");
  for (const ok of [0, 512, "0", "512", "64K", "64k", "512M", "8G", " 16g "]) {
    assert.equal(readArguments(createMachine, { name: "vm", platform: "lima", memory: ok }).options.memory, ok);
  }
  for (const bad of [-1, 1.5, "", " ", "8Q", "8T", "-5M", "12MB", "99999999999999999999G", "9223372036854775808"]) {
    assert.throws(
      () => readArguments(createMachine, { name: "vm", platform: "lima", memory: bad }),
      InvalidArguments,
      `size ${JSON.stringify(bad)}`,
    );
  }

  // Non-empty commit_id
  const read = find("file", "read");
  assert.throws(
    () => readArguments(read, { project: "shop/api", branch: "feat", path: "/a", at: "" }),
    (error) => error instanceof InvalidArguments && /must not be empty/.test(error.message),
  );
  assert.equal(readArguments(read, { project: "shop/api", branch: "feat", path: "/a", at: "abc12345" }).options.at, "abc12345");

  // Structured JSON shapes
  const glob = find("file", "glob");
  assert.deepEqual(
    readArguments(glob, { project: "shop/api", branch: "feat", pattern: "*.rs", patterns: ["src/**/*.rs"] }).options.patterns,
    ["src/**/*.rs"],
  );
  for (const bad of ["src/*.rs", [1], { a: "b" }]) {
    assert.throws(() => readArguments(glob, { project: "shop/api", branch: "feat", pattern: "*.rs", patterns: bad }), InvalidArguments);
  }

  const grep = find("file", "grep");
  assert.deepEqual(
    readArguments(grep, { project: "shop/api", branch: "feat", pattern: "foo", paths: ["/a.txt", "/b.txt"] }).options.paths,
    ["/a.txt", "/b.txt"],
  );
  assert.throws(() => readArguments(grep, { project: "shop/api", branch: "feat", pattern: "foo", paths: "/a.txt" }), InvalidArguments);

  const exec = find("workspace", "exec");
  assert.deepEqual(
    readArguments(exec, { workspace: "host:dev", command: "env", env: { FOO: "bar" } }).options.env,
    { FOO: "bar" },
  );
  for (const bad of [["FOO=bar"], { FOO: 1 }, "FOO=bar"]) {
    assert.throws(() => readArguments(exec, { workspace: "host:dev", command: "env", env: bad }), InvalidArguments);
  }

  const apply = find("file", "apply");
  assert.equal(readArguments(apply, { project: "shop/api", branch: "feat", changes: "--- a/x\n+++ b/x\n" }).positionals[2], "--- a/x\n+++ b/x\n");
  assert.deepEqual(
    readArguments(apply, {
      project: "shop/api",
      branch: "feat",
      changes: [{ op: "write", path: "/a.txt", content: { base64: "YQ==" }, mode: "0644" }],
    }).positionals[2],
    [{ op: "write", path: "/a.txt", content: { base64: "YQ==" }, mode: "0644" }],
  );
  for (const bad of [
    123,
    ["not-an-object"],
    [{ op: "write", bogus: 1 }],
    [{ op: "unknown", path: "/a" }],
    [{ op: "patch", action: "invalid" }],
    [{ op: "write", path: "/a", content: { base64: "not base64!" } }],
  ]) {
    assert.throws(() => readArguments(apply, { project: "shop/api", branch: "feat", changes: bad }), InvalidArguments);
  }

  const merge = find("branch", "merge");
  assert.deepEqual(
    readArguments(merge, {
      project: "shop/api",
      branch: "feat",
      from: "main",
      units: ["src/**", { name: "docs", patterns: ["docs/**"] }],
    }).options.units,
    ["src/**", { name: "docs", patterns: ["docs/**"] }],
  );
  for (const bad of ["src/**", [1], [{ name: "docs" }], [{ name: "docs", patterns: [1] }], [{ name: "docs", patterns: [], extra: true }]]) {
    assert.throws(() => readArguments(merge, { project: "shop/api", branch: "feat", from: "main", units: bad }), InvalidArguments);
  }

  // `with` section enum and uniqueness
  const homeGet = find("home", "get");
  assert.deepEqual(readArguments(homeGet, { with: ["tree", "platforms"] }).options.with, ["tree", "platforms"]);
  assert.throws(
    () => readArguments(homeGet, { with: ["live"] }),
    (error) => error instanceof InvalidArguments && /unknown section "live"/.test(error.message),
  );
  assert.throws(
    () => readArguments(homeGet, { with: ["tree", "tree"] }),
    (error) => error instanceof InvalidArguments && /repeats section "tree"/.test(error.message),
  );
});

