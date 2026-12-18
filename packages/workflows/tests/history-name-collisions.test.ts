import { describe, expect, it } from "vitest";
import { buildHistoryPrefixAll, buildNamePrefix } from "../src/keys.js";
import {
	appendName,
	createEntry,
	createHistorySnapshot,
	createStorage,
	flush,
	getOrCreateMetadata,
	HistoryDivergedError,
	InMemoryDriver,
	Loop,
	loadStorage,
	replayWorkflowFromStep,
	runWorkflow,
	setEntry,
	type WorkflowContextInterface,
} from "../src/testing.js";

function newDriver() {
	const driver = new InMemoryDriver();
	driver.latency = 0;
	return driver;
}

for (const mode of ["yield", "live"] as const) {
	describe(`history name collisions (${mode})`, () => {
		it("executes and reloads flat and nested paths independently", async () => {
			const driver = newDriver();
			const calls: string[] = [];
			const workflow = async (ctx: WorkflowContextInterface) => {
				const flat = await ctx.step("a/b", async () => {
					calls.push("flat");
					return "flat";
				});
				const nested = await ctx.try("a", async (branch) =>
					branch.step("b", async () => {
						calls.push("nested");
						return "nested";
					}),
				);
				return { flat, nested };
			};

			for (let replay = 0; replay < 2; replay++) {
				await expect(
					runWorkflow("wf", workflow, undefined, driver, { mode }).result,
				).resolves.toEqual({
					state: "completed",
					output: { flat: "flat", nested: { ok: true, value: "nested" } },
				});
			}
			expect(calls).toEqual(["flat", "nested"]);
			expect((await loadStorage(driver)).history.entries.size).toBe(2);
		});

		it("rejects replacing a persisted nested path with a flat name", async () => {
			const driver = newDriver();
			await runWorkflow(
				"wf",
				async (ctx) =>
					ctx.try("a", (branch) => branch.step("b", async () => 1)),
				undefined,
				driver,
				{ mode },
			).result;
			let replacementCalls = 0;
			await expect(
				runWorkflow(
					"wf",
					async (ctx) =>
						ctx.step("a/b", async () => {
							replacementCalls++;
							return 2;
						}),
					undefined,
					driver,
					{ mode },
				).result,
			).rejects.toThrow(HistoryDivergedError);
			expect(replacementCalls).toBe(0);
			expect((await loadStorage(driver)).nameRegistry).toEqual(["a", "b"]);
		});

		it("replays reserved names and still rejects actual duplicates", async () => {
			const driver = newDriver();
			const names = ["", "/", "%", "%2F", "%7E", "~0", "//", "%00"];
			const calls: string[] = [];
			const workflow = async (ctx: WorkflowContextInterface) => {
				const outputs: string[] = [];
				for (const name of names) {
					outputs.push(
						await ctx.step(name, async () => {
							calls.push(name);
							return name;
						}),
					);
				}
				return outputs;
			};
			for (let replay = 0; replay < 2; replay++) {
				expect(
					(
						await runWorkflow("wf", workflow, undefined, driver, { mode })
							.result
					).output,
				).toEqual(names);
			}
			expect(calls).toEqual(names);
			await expect(
				runWorkflow(
					"wf",
					async (ctx) => {
						await workflow(ctx);
						await ctx.step("%", async () => "duplicate");
					},
					undefined,
					driver,
					{ mode },
				).result,
			).rejects.toThrow(/Duplicate entry name/);
		});

		it("keeps empty scopes separate from root when adding a version gate", async () => {
			const driver = newDriver();
			await runWorkflow(
				"wf",
				async (ctx) => ctx.step("outside", async () => 1),
				undefined,
				driver,
				{ mode },
			).result;
			const result = await runWorkflow(
				"wf",
				async (ctx) => {
					const version = await ctx.try("", async (scope) =>
						scope.getVersion("gate", 2),
					);
					await ctx.step("outside", async () => 2);
					return version;
				},
				undefined,
				driver,
				{ mode },
			).result;
			expect(result.output).toEqual({ ok: true, value: 2 });
		});

		it("does not prune a flat name that resembles loop iteration history", async () => {
			const driver = newDriver();
			const calls: string[] = [];
			const workflow = async (ctx: WorkflowContextInterface) => {
				await ctx.step("loop/~0/work", async () => {
					calls.push("flat");
					return -1;
				});
				return ctx.loop({
					name: "loop",
					state: 0,
					historyPruneInterval: 1,
					run: async (iteration, state) => {
						const output = await iteration.step("work", async () => {
							calls.push(`iteration-${state}`);
							return state;
						});
						return state === 2 ? Loop.break(output) : Loop.continue(state + 1);
					},
				});
			};
			for (let replay = 0; replay < 2; replay++) {
				expect(
					(
						await runWorkflow("wf", workflow, undefined, driver, { mode })
							.result
					).output,
				).toBe(2);
			}
			expect(calls).toEqual([
				"flat",
				"iteration-0",
				"iteration-1",
				"iteration-2",
			]);
			const storage = await loadStorage(driver);
			const flat = [...storage.history.entries.values()].find(
				(entry) => entry.location.length === 1 && entry.kind.type === "step",
			);
			expect(flat?.kind).toEqual({ type: "step", data: { output: -1 } });
			const retainedIterations = [...storage.history.entries.values()].flatMap(
				(entry) =>
					entry.location.flatMap((segment) =>
						typeof segment === "number" ? [] : [segment.iteration],
					),
			);
			expect([...new Set(retainedIterations)]).toEqual([2]);
		});

		it.each([
			"",
			"queue/~0%",
		])("removes generated queue history for name %j after reload", async (name) => {
			const driver = newDriver();
			await driver.messageDriver.addMessage({
				id: "message",
				name: "inbox",
				data: "payload",
				sentAt: Date.now(),
			});
			const workflow = async (ctx: WorkflowContextInterface) => {
				const messages = await ctx.queue.nextBatch<string>(name, {
					names: ["inbox"],
					count: 1,
					timeout: 1000,
					completable: true,
				});
				for (const message of messages) {
					if (!message.complete)
						throw new Error("Expected completable message");
					await message.complete({ ok: true });
				}
				return messages.map((message) => message.body);
			};
			for (let replay = 0; replay < 2; replay++) {
				const result = await runWorkflow("wf", workflow, undefined, driver, {
					mode,
				}).result;
				expect(result).toEqual({ state: "completed", output: ["payload"] });
			}
			expect(
				await driver.messageDriver.receiveMessages({
					names: ["inbox"],
					count: 1,
					completable: true,
				}),
			).toEqual([]);
			const updated = await runWorkflow(
				"wf",
				async (ctx) => {
					await ctx.removed(name, "message");
					return ctx.step("after", async () => "updated");
				},
				undefined,
				driver,
				{ mode },
			).result;
			expect(updated).toEqual({ state: "completed", output: "updated" });
		});

		it("rolls back colliding-looking steps with their own outputs", async () => {
			const driver = newDriver();
			const rollbacks: string[] = [];
			await expect(
				runWorkflow(
					"wf",
					async (ctx) => {
						await ctx.rollbackCheckpoint("checkpoint");
						await ctx.step({
							name: "a/b",
							run: async () => "flat",
							rollback: async (_ctx, output) => {
								rollbacks.push(output);
							},
						});
						await ctx.try("a", async (branch) =>
							branch.step({
								name: "b",
								run: async () => "nested",
								rollback: async (_ctx, output) => {
									rollbacks.push(output);
								},
							}),
						);
						throw new Error("rollback");
					},
					undefined,
					driver,
					{ mode },
				).result,
			).rejects.toThrow("rollback");
			expect(rollbacks).toEqual(["nested", "flat"]);
		});

		it("keeps concurrent join branches independent through reload", async () => {
			const driver = newDriver();
			const started = Promise.withResolvers<void>();
			let calls = 0;
			const work = async (output: string) => {
				if (++calls === 2) started.resolve();
				await started.promise;
				return output;
			};
			const workflow = async (ctx: WorkflowContextInterface) =>
				ctx.join("join", {
					"a/b": { run: (branch) => branch.step("work", () => work("flat")) },
					a: {
						run: (branch) =>
							branch.try("b", (nested) =>
								nested.step("work", () => work("nested")),
							),
					},
				});
			for (let replay = 0; replay < 2; replay++) {
				expect(
					(
						await runWorkflow("wf", workflow, undefined, driver, { mode })
							.result
					).output,
				).toEqual({ "a/b": "flat", a: { ok: true, value: "nested" } });
			}
			expect(calls).toBe(2);
		});

		it("prunes and cancels the race loser without losing the winner's history", async () => {
			const driver = newDriver();
			const loserStarted = Promise.withResolvers<void>();
			let calls = 0;
			let aborted = false;
			const workflow = async (ctx: WorkflowContextInterface) =>
				ctx.race("race", [
					{
						name: "a/b",
						run: (branch) =>
							branch.step("work", async () => {
								calls++;
								await loserStarted.promise;
								return "winner";
							}),
					},
					{
						name: "a",
						run: (branch) =>
							branch
								.try("b", (nested) =>
									nested.step("work", async () => {
										const { abortSignal } = nested;
										calls++;
										loserStarted.resolve();
										await new Promise<void>((resolve) => {
											const onAbort = () => {
												aborted = true;
												resolve();
											};
											if (abortSignal.aborted) onAbort();
											else
												abortSignal.addEventListener("abort", onAbort, {
													once: true,
												});
										});
										return "loser";
									}),
								)
								.then((result) => {
									if (!result.ok) throw new Error("Loser branch failed");
									return result.value;
								}),
					},
				]);
			for (let replay = 0; replay < 2; replay++) {
				expect(
					(
						await runWorkflow("wf", workflow, undefined, driver, { mode })
							.result
					).output,
				).toEqual({ winner: "a/b", value: "winner" });
			}
			expect(aborted).toBe(true);
			expect(calls).toBe(2);
			const storage = await loadStorage(driver);
			const steps = [...storage.history.entries.values()].filter(
				(entry) => entry.kind.type === "step",
			);
			expect(steps).toHaveLength(1);
			expect(steps[0].kind).toEqual({
				type: "step",
				data: { output: "winner" },
			});
		});
	});
}

it("loads distinct existing binary rows without changing their persisted representation", async () => {
	const driver = newDriver();
	const storage = createStorage();
	const locations = [
		appendName(storage, [], "a/b"),
		appendName(storage, appendName(storage, [], "a"), "b"),
	];
	for (const [index, location] of locations.entries()) {
		const entry = createEntry(location, {
			type: "step",
			data: { output: index === 0 ? "flat" : "nested" },
		});
		// Bypass the old ambiguous map key to model two already persisted typed rows.
		storage.history.entries.set(`row-${index}`, entry);
		getOrCreateMetadata(storage, entry.id).status = "completed";
	}
	await flush(storage, driver);
	const rows = await driver.list(buildHistoryPrefixAll());
	const names = await driver.list(buildNamePrefix());
	expect(rows).toHaveLength(2);
	const reloaded = await loadStorage(driver);
	expect(reloaded.history.entries.size).toBe(2);
	for (const entry of reloaded.history.entries.values()) entry.dirty = true;
	reloaded.flushedNameCount = 0;
	await flush(reloaded, driver);
	expect(await driver.list(buildHistoryPrefixAll())).toEqual(rows);
	expect(await driver.list(buildNamePrefix())).toEqual(names);
	const result = await runWorkflow(
		"wf",
		async (ctx) => {
			const flat = await ctx.step("a/b", async () => {
				throw new Error("reran flat");
			});
			const nested = await ctx.try("a", (branch) =>
				branch.step("b", async () => {
					throw new Error("reran nested");
				}),
			);
			return { flat, nested };
		},
		undefined,
		driver,
	).result;
	expect(result.output).toEqual({
		flat: "flat",
		nested: { ok: true, value: "nested" },
	});
});

it("preserves existing replay boundaries when reserved names have equal timestamps", async () => {
	const driver = newDriver();
	const storage = createStorage();
	const names = ["/", "%"].sort((a, b) => a.localeCompare(b));
	const entries = names.map((name) => {
		const location = appendName(storage, [], name);
		const entry = createEntry(location, {
			type: "step",
			data: { output: name },
		});
		storage.history.entries.set(name, entry);
		const metadata = getOrCreateMetadata(storage, entry.id);
		metadata.status = "completed";
		metadata.createdAt = 1;
		return entry;
	});
	await flush(storage, driver);
	const snapshot = await replayWorkflowFromStep("wf", driver, entries[1].id);
	expect(snapshot.entries.map((entry) => entry.id)).toEqual([entries[0].id]);
	expect((await loadStorage(driver)).history.entries.size).toBe(1);
});

it.each([
	"ABC",
	"ACB",
	"BAC",
	"BCA",
	"CAB",
	"CBA",
])("preserves stable replay ties for Unicode-equivalent paths registered in order %s", async (order) => {
	const driver = newDriver();
	const storage = createStorage();
	const ids: Record<string, string> = {};
	for (const label of order) {
		// A and B have identical display paths; C is canonically equivalent.
		const location =
			label === "B"
				? appendName(storage, appendName(storage, [], "x"), "é")
				: appendName(storage, [], label === "A" ? "x/é" : "x/e\u0301");
		const entry = createEntry(location, {
			type: "step",
			data: { output: label },
		});
		setEntry(storage, location, entry);
		ids[label] = entry.id;
		const metadata = getOrCreateMetadata(storage, entry.id);
		metadata.status = "completed";
		metadata.createdAt = 1;
	}
	await flush(storage, driver);
	const snapshot = await replayWorkflowFromStep("wf", driver, ids.B);
	// The legacy comparator regards all three paths as equal. Preserve
	// their persisted order instead of deleting an earlier side effect.
	const expected = [...order.slice(0, order.indexOf("B"))].map(
		(label) => ids[label],
	);
	expect(snapshot.entries.map((entry) => entry.id).sort()).toEqual(
		expected.sort(),
	);
	expect((await loadStorage(driver)).history.entries.size).toBe(
		expected.length,
	);
});

it("preserves history snapshot ordering for existing distinct names", () => {
	const storage = createStorage();
	for (const name of ["a", "~"]) {
		const location = appendName(storage, [], name);
		const entry = createEntry(location, {
			type: "step",
			data: { output: name },
		});
		setEntry(storage, location, entry);
	}
	expect(
		createHistorySnapshot(storage).entries.map((entry) => entry.kind),
	).toEqual([
		{ type: "step", data: { output: "a" } },
		{ type: "step", data: { output: "~" } },
	]);
});
