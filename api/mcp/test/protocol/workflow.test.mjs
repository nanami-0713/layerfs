// M2: real SDK Client + StdioClientTransport against `node src/server.js` on a
// Disposable temp home: initialize, tools/list, a real Store/project/Branch/file
// workflow, project.export with progress, refusals, scope and profiles.
import { test } from "node:test";
import assert from "node:assert/strict";
import { existsSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { table } from "@layerfs/node";
import { ToolSchema } from "@modelcontextprotocol/sdk/types.js";
import { tools as toolsOfProfile } from "../../src/profiles.js";
import { call, connect, value, workspace } from "../helpers.mjs";

const hostMachine = process.platform === "darwin" ? "macos-host" : "linux-host";
const calls = (profile) => toolsOfProfile(table, profile).length;
const names = (profile) => toolsOfProfile(table, profile).map((spec) => `${spec.family}_${spec.call}`);

test("a real workflow, refusals, progress, scope and the two profiles", async () => {
  const box = workspace("workflow", { "a.txt": "hello\n", "sub/b.txt": "bee\n" });
  let server;
  try {
    server = await connect({ root: box.root, profile: "admin", extra: ["--export-root", box.root] });
    assert.equal(server.client.getServerVersion()?.name, "layerfs-mcp");

    const listed = await server.client.listTools();
    assert.equal(listed.tools.length, calls("admin"));
    // the admin profile lists work + admin: every call, since each 2.0 row names
    // its own profile and no row is a UI-only one
    assert.equal(listed.tools.length, table.length);
    assert.ok(!listed.tools.some((tool) => tool.name.startsWith("doctor_")));
    assert.equal(new Set(listed.tools.map((tool) => tool.name)).size, calls("admin"));
    for (const tool of listed.tools) ToolSchema.parse(tool);

    const run = async (name, args, options) => value((await call(server.client, name, args, options)).result);

    const store = await run("store_create", { name: "shop", detail: true });
    assert.equal(store.store, "shop");
    assert.equal(store.engine, "sqlite");

    const project = await run("project_init", { project: "shop/api", folder: box.source, detail: true });
    assert.equal(project.project, "shop/api");

    const fork = await run("branch_fork", { project: "shop/api", name: "feat", from: "main", detail: true });
    assert.equal(fork.outcome, "forked");
    // the namespace branch a folder scope composes: <scope branch>.<call branch>
    const namespaced = await run("branch_fork", { project: "shop/api", name: "feat.main", from: "main", detail: true });
    assert.equal(namespaced.outcome, "forked");

    const write = await run("file_write", {
      project: "shop/api",
      branch: "feat",
      path: "/new.txt",
      content: "from mcp\n",
      message: "one file",
      detail: true,
    });
    assert.equal(write.outcome, "committed");
    assert.equal(write.message, "one file");

    const read = await run("file_read", { project: "shop/api", branch: "feat", path: "/new.txt" });
    assert.equal(read.text, "from mcp\n");

    const list = await run("file_list", { project: "shop/api", branch: "feat", path: "/" });
    assert.deepEqual(list.items.map((item) => item.path).sort(), ["/a.txt", "/new.txt", "/sub"]);

    const commits = await run("commit_list", { project: "shop/api", branch: "feat" });
    assert.equal(commits.items.length, 1);
    assert.equal(commits.items[0].message, "one file");

    const diff = await run("commit_diff", { project: "shop/api", ref: "feat", from: "main" });
    assert.deepEqual(diff.items.map((item) => [item.path, item.change]), [["/new.txt", "added"]]);

    const merge = await run("branch_merge", { project: "shop/api", branch: "feat", from: "main", into: "merged", detail: true });
    assert.equal(merge.branch, "merged");

    const exported = await call(
      server.client,
      "project_export",
      { project: "shop/api", destination: box.out, branch: "merged", build_against: project.commit },
      { progress: true },
    );
    // project.export answers its counts; the merged Branch's new.txt below shows which Branch it wrote
    const answer = value(exported.result);
    assert.equal(answer.file_count, 3);
    assert.ok(existsSync(join(box.out, "new.txt")));
    assert.equal(readFileSync(join(box.out, "new.txt"), "utf8"), "from mcp\n");
    assert.ok(exported.progress.length >= 1, "the client received no progress before the result");
    exported.progress.forEach((entry, index) => assert.equal(entry.progress, index + 1, "progress must increase"));
    assert.match(exported.progress.at(-1).message, /finalize/);

    const refused = (await call(server.client, "branch_get", { project: "shop/api", branch: "nope" })).result;
    assert.equal(refused.isError, true);
    const body = JSON.parse(refused.content[0].text);
    assert.equal(body.error, "NotFound");
    assert.equal(body.code, undefined);
    assert.equal(refused.content.length, 1, "a known refusal has no uncertainty note");

    await assert.rejects(
      server.client.callTool({ name: "not_a_tool", arguments: {} }),
      (error) => error.code === -32602 && /unknown tool/.test(error.message),
    );
    // retired in 2.0 (spec 4): the old tool name does not exist
    await assert.rejects(
      server.client.callTool({ name: "project_remove", arguments: { project: "shop/api" } }),
      (error) => error.code === -32602 && /unknown tool/.test(error.message),
    );
    await assert.rejects(
      server.client.callTool({ name: "store_create", arguments: { name: 5 } }),
      (error) => error.code === -32602 && /name.*must be text/.test(error.message),
    );
    await assert.rejects(
      server.client.callTool({ name: "store_create", arguments: { name: "x", extra: true } }),
      (error) => error.code === -32602 && /unknown argument "extra"/.test(error.message),
    );
    await assert.rejects(
      server.client.callTool({ name: "store_create", arguments: {} }),
      (error) => error.code === -32602 && /required argument "name"/.test(error.message),
    );
    // the SDK's request schema refuses a non-object `arguments` before the handler
    await assert.rejects(
      server.client.callTool({ name: "project_list", arguments: [] }),
      (error) => error.code === -32603,
    );

    // a migrated call (call surface 2.0) takes `detail` and its sections
    const homeGet = listed.tools.find((tool) => tool.name === "home_get");
    assert.deepEqual(homeGet.inputSchema.properties.with.items.enum, ["platforms", "tree"]);
    assert.deepEqual(Object.keys(await run("home_get", {})), ["home", "state", "version", "generation"]);
    const long = await run("home_get", { detail: true, with: ["tree"] });
    assert.deepEqual(Object.keys(long).slice(-4), ["bundle", "daemon", "cache", "tree"]);
    assert.ok(long.tree.machines.some((machine) => machine.machine === hostMachine));
    assert.ok(long.tree.stores.some((store) => store.store === "shop" && store.machine === hostMachine));
    // a section the entry does not list is the library's refusal, in its shape
    const unlisted = (await call(server.client, "home_get", { with: ["live"] })).result;
    assert.equal(unlisted.isError, true);
    assert.deepEqual(Object.keys(JSON.parse(unlisted.content[0].text)), ["error", "message"]);
    await assert.rejects(
      server.client.callTool({ name: "home_get", arguments: { detail: "yes" } }),
      (error) => error.code === -32602 && /detail.*must be true or false/.test(error.message),
    );
    // every call is migrated now (batch 3: project and file): project_list takes `detail` too
    const projects = await run("project_list", { detail: true });
    assert.deepEqual(projects.items.map((item) => item.project), ["shop/api"]);
    await server.close();
    server = null;

    // the work profile: the same home, no administrative tools
    const work = await connect({ root: box.root, profile: "work" });
    const workList = await work.client.listTools();
    assert.equal(workList.tools.length, calls("work"));
    assert.equal(workList.tools.length, 29);
    const workNames = new Set(workList.tools.map((tool) => tool.name));
    for (const name of names("work")) assert.ok(workNames.has(name), `${name} is missing from work`);
    for (const name of [
      "sandbox_create",
      "sandbox_list",
      "sandbox_get",
      "sandbox_remove",
      "workspace_mount",
      "workspace_unmount",
      "workspace_changes",
      "project_list",
      "project_get",
      "branch_list",
      "branch_get",
      "commit_get",
      "file_stat",
    ]) {
      assert.ok(workNames.has(name), `${name} must be available in work`);
    }
    for (const name of names("admin").filter((name) => !names("work").includes(name))) {
      assert.ok(!workNames.has(name), `${name} is an admin tool in the work profile`);
    }
    for (const prefix of ["home_", "store_", "machine_", "backup_", "project_init", "project_delete", "project_hide_path", "branch_remove"]) {
      assert.ok(![...workNames].some((name) => name.startsWith(prefix)), `${prefix} in the work profile`);
    }
    const workRun = async (name, args) => value((await call(work.client, name, args)).result);
    const workProjects = await workRun("project_list", {});
    assert.deepEqual(workProjects.items.map((item) => item.project), ["shop/api"]);
    const workProject = await workRun("project_get", { project: "shop/api" });
    assert.equal(workProject.store, "shop");
    const workBranches = await workRun("branch_list", { project: "shop/api" });
    assert.ok(workBranches.items.some((item) => item.branch === "feat"));
    const workBranch = await workRun("branch_get", { project: "shop/api", branch: "feat" });
    assert.equal(workBranch.commit, write.commit);
    const workCommit = await workRun("commit_get", { project: "shop/api", commit: write.commit, branch: "feat" });
    assert.equal(workCommit.message, "one file");
    const workStat = await workRun("file_stat", { project: "shop/api", branch: "feat", path: "/sub/b.txt" });
    assert.equal(workStat.type, "file");
    const workSandboxes = await workRun("sandbox_list", {});
    assert.deepEqual(workSandboxes.items, []);
    const missingSandboxGet = (await call(work.client, "sandbox_get", { sandbox: "no-such-sb" })).result;
    assert.equal(missingSandboxGet.isError, true);
    assert.equal(JSON.parse(missingSandboxGet.content[0].text).error, "NotFound");
    const missingSandboxRemove = (await call(work.client, "sandbox_remove", { sandbox: "no-such-sb" })).result;
    assert.equal(missingSandboxRemove.isError, true);
    assert.equal(JSON.parse(missingSandboxRemove.content[0].text).error, "NotFound");
    // host-mount options are refused before invoking the library on --profile work
    for (const bad of [
      { project: "shop/api", branch: "feat", host: true },
      { project: "shop/api", branch: "feat", path: join(box.root, "host-mnt") },
      { project: "shop/api", branch: "feat", allow_other: true },
      { project: "shop/api", branch: "feat", host: true, path: join(box.root, "host-mnt"), allow_other: true },
    ]) {
      const hostMount = (await call(work.client, "workspace_mount", bad)).result;
      assert.equal(hostMount.isError, true);
      const err = JSON.parse(hostMount.content[0].text);
      assert.equal(err.error, "InvalidInput");
      assert.match(err.message, /--profile work/);
    }
    const sandboxMount = (await call(work.client, "workspace_mount", { project: "shop/api", branch: "feat", sandbox: "no-such-sb" })).result;
    assert.equal(sandboxMount.isError, true);
    assert.equal(JSON.parse(sandboxMount.content[0].text).error, "NotFound");
    const scopedRead = await call(work.client, "file_read", { project: "shop/api", branch: "feat", path: "/sub/b.txt" });
    assert.equal(value(scopedRead.result).text, "bee\n");
    await work.close();

    // a folder scope: the library refuses everything outside it
    const scoped = await connect({
      root: box.root,
      profile: "admin",
      scope: { project: "shop/api", folder: "/sub", branch: "feat" },
      // a root, so the library's own scope refusal is what answers the export
      extra: ["--export-root", box.root],
    });
    const storeRefusal = (await call(scoped.client, "store_list", {})).result;
    assert.equal(storeRefusal.isError, true);
    assert.match(JSON.parse(storeRefusal.content[0].text).message, /out of scope/);

    const exportRefusal = (await call(scoped.client, "project_export", {
      project: "shop/api",
      destination: join(box.root, "scoped-out"),
    })).result;
    assert.equal(exportRefusal.isError, true);
    assert.match(JSON.parse(exportRefusal.content[0].text).message, /out of scope/);

    const inside = await call(scoped.client, "file_read", { project: "shop/api", branch: "main", path: "/sub/b.txt" });
    assert.equal(value(inside.result).text, "bee\n", "a scope that refuses everything would still pass the refusals");

    const pathRefusal = (await call(scoped.client, "file_read", { project: "shop/api", branch: "feat", path: "/a.txt" })).result;
    assert.equal(pathRefusal.isError, true);
    assert.match(JSON.parse(pathRefusal.content[0].text).message, /out of scope: path/);
    await scoped.close();
  } finally {
    if (server) await server.close().catch(() => {});
    box.remove();
  }
});
