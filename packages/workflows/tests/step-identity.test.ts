import { describe, expect, it } from "vitest";
import {
	InMemoryDriver,
	type KVWrite,
	Loop,
	runWorkflow,
	type WorkflowContextInterface,
} from "../src/testing.js";

function newDriver() {
	const driver = new InMemoryDriver();
	driver.latency = 0;
	return driver;
}

class CrashDriver extends InMemoryDriver {
	crashed = false;

	override async batch(writes: KVWrite[]): Promise<void> {
		if (this.crashed) throw new Error("process stopped before checkpoint");
		await super.batch(writes);
	}
}

for (const mode of ["yield", "live"] as const) {
	describe(`step identity (${mode})`, () => {
		it("exposes a distinct identity through both step and tryStep overloads", async () => {
			const keys: string[] = [];
			const result = await runWorkflow(
				"wf",
				async (ctx) => {
					await ctx.step("short", async (step) => {
						keys.push(step?.stepKey);
					});
					await ctx.step({
						name: "configured",
						run: async (step) => {
							keys.push(step?.stepKey);
						},
					});
					await ctx.tryStep("try-short", async (step) => {
						keys.push(step?.stepKey);
					});
					await ctx.tryStep({
						name: "try-configured",
						run: async (step) => {
							keys.push(step?.stepKey);
						},
					});
				},
				undefined,
				newDriver(),
				{ mode },
			).result;
			expect(result.state).toBe("completed");
			expect(keys).toHaveLength(4);
			for (const key of keys) expect(key).toBeTypeOf("string");
			expect(new Set(keys).size).toBe(4);
		});

		it("distinguishes iterations and nested parallel branches", async () => {
			const keys: string[] = [];
			await runWorkflow(
				"wf",
				async (ctx) => {
					await ctx.loop({
						name: "notify",
						state: 0,
						run: async (loopCtx, iteration) => {
							await loopCtx.join("recipients", {
								a: {
									run: async (branch) =>
										branch.step("send", async (step) => {
											keys.push(step?.stepKey);
										}),
								},
								b: {
									run: async (branch) =>
										branch.step("send", async (step) => {
											keys.push(step?.stepKey);
										}),
								},
							});
							return iteration === 1
								? Loop.break(undefined)
								: Loop.continue(iteration + 1);
						},
					});
				},
				undefined,
				newDriver(),
				{ mode },
			).result;
			expect(keys).toHaveLength(4);
			expect(new Set(keys).size).toBe(4);
		});

		it("keeps the identity across retries", async () => {
			const keys: string[] = [];
			const driver = newDriver();
			const run = async (ctx: WorkflowContextInterface) =>
				ctx.step({
					name: "send",
					retryBackoffBase: 0,
					retryBackoffMax: 0,
					run: async (step) => {
						keys.push(step?.stepKey);
						if (keys.length === 1) throw new Error("try again");
						return "sent";
					},
				});
			let result = await runWorkflow("wf", run, undefined, driver, { mode })
				.result;
			if (result.state === "sleeping") {
				result = await runWorkflow("wf", run, undefined, driver, { mode })
					.result;
			}
			expect(result.output).toBe("sent");
			expect(keys).toHaveLength(2);
			expect(keys[0]).toBeTypeOf("string");
			expect(keys[1]).toBe(keys[0]);
		});

		it("keeps the identity after an uncheckpointed crash and skips completed callbacks on replay", async () => {
			const driver = new CrashDriver();
			driver.latency = 0;
			const keys: string[] = [];
			const run = async (ctx: WorkflowContextInterface) =>
				ctx.step("send", async (step) => {
					keys.push(step?.stepKey);
					if (keys.length === 1) driver.crashed = true;
					return "sent";
				});
			await expect(
				runWorkflow("wf", run, undefined, driver, { mode }).result,
			).rejects.toThrow("process stopped");
			driver.crashed = false;
			await expect(
				runWorkflow("wf", run, undefined, driver, { mode }).result,
			).resolves.toMatchObject({ state: "completed", output: "sent" });
			await runWorkflow("wf", run, undefined, driver, { mode }).result;
			expect(keys).toHaveLength(2);
			expect(keys[0]).toBeTypeOf("string");
			expect(keys[1]).toBe(keys[0]);
		});

		it("uses the originating step identity for rollback", async () => {
			const forward: string[] = [];
			const backward: string[] = [];
			await expect(
				runWorkflow(
					"wf",
					async (ctx) => {
						await ctx.rollbackCheckpoint("start");
						for (const name of ["first", "second"]) {
							await ctx.step({
								name,
								run: async (step) => {
									forward.push(step?.stepKey);
								},
								rollback: async (step) => {
									backward.push(step.stepKey);
								},
							});
						}
						throw new Error("undo");
					},
					undefined,
					newDriver(),
					{ mode },
				).result,
			).rejects.toThrow("undo");
			for (const key of forward) expect(key).toBeTypeOf("string");
			expect(backward).toEqual([...forward].reverse());
			expect(new Set(backward).size).toBe(2);
		});

		it("keeps iteration one distinct and stable when it crashes before checkpointing", async () => {
			const driver = new CrashDriver();
			driver.latency = 0;
			const keys: string[][] = [[], []];
			const run = async (ctx: WorkflowContextInterface) =>
				ctx.loop({
					name: "notify",
					state: 0,
					run: async (branch, iteration) => {
						await branch.step("send", async (step) => {
							keys[iteration].push(step.stepKey);
							if (iteration === 1 && keys[1].length === 1)
								driver.crashed = true;
						});
						return iteration === 1
							? Loop.break("sent")
							: Loop.continue(iteration + 1);
					},
				});
			await expect(
				runWorkflow("wf", run, undefined, driver, { mode }).result,
			).rejects.toThrow("process stopped");
			driver.crashed = false;
			await expect(
				runWorkflow("wf", run, undefined, driver, { mode }).result,
			).resolves.toMatchObject({ state: "completed", output: "sent" });
			expect(keys[0]).toHaveLength(1);
			expect(keys[1]).toHaveLength(2);
			expect(keys[0][0]).toBeTypeOf("string");
			expect(keys[1][0]).toBeTypeOf("string");
			expect(keys[1][0]).not.toBe(keys[0][0]);
			expect(keys[1][1]).toBe(keys[1][0]);
		});

		it("distinguishes nested loop iterations", async () => {
			const keys: string[] = [];
			await runWorkflow(
				"wf",
				async (ctx) =>
					ctx.loop({
						name: "outer",
						state: 0,
						run: async (outer, i) => {
							await outer.loop({
								name: "inner",
								state: 0,
								run: async (inner, j) => {
									await inner.step("send", async (step) => {
										keys.push(step.stepKey);
									});
									return j === 1 ? Loop.break(undefined) : Loop.continue(j + 1);
								},
							});
							return i === 1 ? Loop.break(undefined) : Loop.continue(i + 1);
						},
					}),
				undefined,
				newDriver(),
				{ mode },
			).result;
			expect(keys).toHaveLength(4);
			expect(new Set(keys).size).toBe(4);
		});

		it("distinguishes overlapping race branches", async () => {
			const gate = Promise.withResolvers<void>();
			const keys: string[] = [];
			await runWorkflow(
				"wf",
				async (ctx) =>
					ctx.race(
						"race",
						["a", "b"].map((name) => ({
							name,
							run: async (branch) =>
								branch.step("send", async (step) => {
									keys.push(step.stepKey);
									if (keys.length === 2) gate.resolve();
									await gate.promise;
								}),
						})),
					),
				undefined,
				newDriver(),
				{ mode },
			).result;
			expect(keys).toHaveLength(2);
			expect(new Set(keys).size).toBe(2);
		});

		it("keeps forward and rollback identities read-only at runtime", async () => {
			const writes: boolean[] = [];
			await expect(
				runWorkflow(
					"wf",
					async (ctx) => {
						await ctx.rollbackCheckpoint("start");
						await ctx.step({
							name: "send",
							run: async (step) => {
								writes.push(Reflect.set(step, "stepKey", "changed"));
							},
							rollback: async (step) => {
								writes.push(Reflect.set(step, "stepKey", "changed"));
							},
						});
						throw new Error("undo");
					},
					undefined,
					newDriver(),
					{ mode },
				).result,
			).rejects.toThrow("undo");
			expect(writes).toEqual([false, false]);
		});
	});
}

async function keyFrom(
	workflowId: string,
	run: (ctx: WorkflowContextInterface) => Promise<unknown>,
) {
	return (await runWorkflow(workflowId, run, undefined, newDriver()).result)
		.output;
}

describe("step identity encoding", () => {
	it("distinguishes workflow IDs containing separators", async () => {
		const first = await keyFrom("a:b", async (ctx) =>
			ctx.step("c", async (step) => step?.stepKey),
		);
		const second = await keyFrom("a", async (ctx) =>
			ctx.step("b:c", async (step) => step?.stepKey),
		);
		expect(first).toBeTypeOf("string");
		expect(second).toBeTypeOf("string");
		expect(second).not.toBe(first);
	});

	it("distinguishes a slash in a name from nested scopes", async () => {
		const flat = await keyFrom("wf", async (ctx) =>
			ctx.step("a/b", async (step) => step?.stepKey),
		);
		const nested = await keyFrom("wf", async (ctx) => {
			const result = await ctx.try("a", async (branch) =>
				branch.step("b", async (step) => step?.stepKey),
			);
			return result.ok ? result.value : undefined;
		});
		expect(flat).toBeTypeOf("string");
		expect(nested).toBeTypeOf("string");
		expect(nested).not.toBe(flat);
	});

	it("distinguishes a literal loop marker from an iteration", async () => {
		const literal = await keyFrom("wf", async (ctx) =>
			ctx.try("notify", async (branch) => {
				const result = await branch.try("~0", async (inner) =>
					inner.step("send", async (step) => step?.stepKey),
				);
				return result.ok ? result.value : undefined;
			}),
		);
		const iteration = await keyFrom("wf", async (ctx) =>
			ctx.loop({
				name: "notify",
				state: 0,
				run: async (branch) =>
					Loop.break(await branch.step("send", async (step) => step?.stepKey)),
			}),
		);
		expect(iteration).toBeTypeOf("string");
		expect(literal).toMatchObject({ ok: true });
		expect((literal as { value: string }).value).toBeTypeOf("string");
		expect(iteration).not.toBe((literal as { value: string }).value);
	});

	it("does not depend on name registry indices", async () => {
		const first = await keyFrom("wf", async (ctx) =>
			ctx.step("send", async (step) => step?.stepKey),
		);
		const second = await keyFrom("wf", async (ctx) => {
			await ctx.step("unrelated", async () => {});
			return ctx.step("send", async (step) => step?.stepKey);
		});
		expect(first).toBeTypeOf("string");
		expect(second).toBe(first);
	});
});
