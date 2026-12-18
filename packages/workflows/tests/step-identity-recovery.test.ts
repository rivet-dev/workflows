import { describe, expect, it } from "vitest";
import {
	InMemoryDriver,
	type KVWrite,
	Loop,
	loadStorage,
	replayWorkflowFromStep,
	runWorkflow,
	StepExhaustedError,
	type WorkflowContextInterface,
} from "../src/testing.js";

class CrashDriver extends InMemoryDriver {
	crashed = false;

	override async batch(writes: KVWrite[]): Promise<void> {
		if (this.crashed) throw new Error("process stopped before checkpoint");
		await super.batch(writes);
	}
}

function newDriver() {
	const driver = new CrashDriver();
	driver.latency = 0;
	return driver;
}

for (const mode of ["yield", "live"] as const) {
	describe(`step identity recovery (${mode})`, () => {
		it("preserves the key when a timed-out callback overlaps its retry", async () => {
			const driver = newDriver();
			const late = Promise.withResolvers<void>();
			const keys: string[] = [];
			const run = async (ctx: WorkflowContextInterface) =>
				ctx.step({
					name: "send",
					timeout: 10,
					retryOnTimeout: true,
					retryBackoffBase: 0,
					retryBackoffMax: 0,
					run: async (step) => {
						keys.push(step.stepKey);
						if (keys.length === 1) await late.promise;
						return step.stepKey;
					},
				});
			let result = await runWorkflow("wf", run, undefined, driver, { mode })
				.result;
			if (result.state === "sleeping")
				result = await runWorkflow("wf", run, undefined, driver, { mode })
					.result;
			expect(result.state).toBe("completed");
			expect(keys).toHaveLength(2);
			expect(keys[0]).toBeTypeOf("string");
			expect(keys[1]).toBe(keys[0]);
			late.resolve();
		});

		it("preserves an ephemeral step's key after storage loss", async () => {
			const driver = newDriver();
			const keys: string[] = [];
			const run = async (ctx: WorkflowContextInterface) => {
				await ctx.step({
					name: "send",
					ephemeral: true,
					run: async (step) => {
						keys.push(step.stepKey);
						if (keys.length === 1) driver.crashed = true;
					},
				});
			};
			await expect(
				runWorkflow("wf", run, undefined, driver, { mode }).result,
			).rejects.toThrow("process stopped");
			driver.crashed = false;
			await expect(
				runWorkflow("wf", run, undefined, driver, { mode }).result,
			).resolves.toMatchObject({ state: "completed" });
			expect(keys).toHaveLength(2);
			for (const key of keys) expect(key).toBeTypeOf("string");
			expect(keys[1]).toBe(keys[0]);
		});

		it("preserves the logical key after exhausted retries are recovered", async () => {
			const driver = newDriver();
			const keys: string[] = [];
			const run = async (ctx: WorkflowContextInterface) =>
				ctx.step({
					name: "send",
					maxRetries: 0,
					run: async (step) => {
						keys.push(step.stepKey);
						if (keys.length === 1) throw new Error("unavailable");
						return "sent";
					},
				});
			const first = runWorkflow("wf", run, undefined, driver, { mode });
			await expect(first.result).rejects.toThrow(StepExhaustedError);
			await first.recover();
			await expect(
				runWorkflow("wf", run, undefined, driver, { mode }).result,
			).resolves.toMatchObject({ state: "completed", output: "sent" });
			expect(keys).toHaveLength(2);
			for (const key of keys) expect(key).toBeTypeOf("string");
			expect(keys[1]).toBe(keys[0]);
		});

		it("preserves the logical key when explicit replay recreates the history entry", async () => {
			const driver = newDriver();
			const keys: string[] = [];
			const run = async (ctx: WorkflowContextInterface) =>
				ctx.step("send", async (step) => {
					keys.push(step.stepKey);
				});
			await runWorkflow("wf", run, undefined, driver, { mode }).result;
			const before = (await loadStorage(driver)).history.entries.get("send");
			expect(before).toBeDefined();
			await replayWorkflowFromStep("wf", driver, before?.id);
			await runWorkflow("wf", run, undefined, driver, { mode }).result;
			const after = (await loadStorage(driver)).history.entries.get("send");
			expect(after?.id).not.toBe(before?.id);
			expect(keys).toHaveLength(2);
			for (const key of keys) expect(key).toBeTypeOf("string");
			expect(keys[1]).toBe(keys[0]);
		});

		it("survives a crash after earlier loop iterations have been pruned", async () => {
			const driver = newDriver();
			const keys: string[][] = Array.from({ length: 5 }, () => []);
			const run = async (ctx: WorkflowContextInterface) =>
				ctx.loop({
					name: "notify",
					state: 0,
					historyPruneInterval: 1,
					historySize: 0,
					run: async (branch, iteration) => {
						await branch.step("send", async (step) => {
							keys[iteration].push(step.stepKey);
							if (iteration === 3 && keys[3].length === 1)
								driver.crashed = true;
						});
						return iteration === 4
							? Loop.break(undefined)
							: Loop.continue(iteration + 1);
					},
				});
			await expect(
				runWorkflow("wf", run, undefined, driver, { mode }).result,
			).rejects.toThrow("process stopped");
			driver.crashed = false;
			await expect(
				runWorkflow("wf", run, undefined, driver, { mode }).result,
			).resolves.toMatchObject({ state: "completed" });
			expect(keys.map((values) => values.length)).toEqual([1, 1, 1, 2, 1]);
			for (const key of keys.flat()) expect(key).toBeTypeOf("string");
			expect(new Set(keys.map((values) => values[0])).size).toBe(5);
			expect(keys[3][1]).toBe(keys[3][0]);
		});

		it("preserves each originating key while rollback resumes after eviction", async () => {
			const driver = newDriver();
			const entered = Promise.withResolvers<void>();
			const release = Promise.withResolvers<void>();
			const forward = new Map<string, string>();
			const backward: Array<[string, string]> = [];
			const run = async (ctx: WorkflowContextInterface) => {
				await ctx.rollbackCheckpoint("start");
				for (const name of ["first", "second"])
					await ctx.step({
						name,
						run: async (step) => {
							forward.set(name, step.stepKey);
							return name;
						},
						rollback: async (step, output) => {
							backward.push([output, step.stepKey]);
							if (backward.length === 1) {
								entered.resolve();
								await release.promise;
								if (step.isEvicted()) return;
							}
						},
					});
				throw new Error("undo");
			};
			const first = runWorkflow("wf", run, undefined, driver, { mode });
			await entered.promise;
			first.evict();
			await expect(first.result).resolves.toMatchObject({
				state: "rolling_back",
			});
			release.resolve();
			await expect(
				runWorkflow("wf", run, undefined, driver, { mode }).result,
			).rejects.toThrow("undo");
			expect(backward.map(([name]) => name)).toEqual([
				"second",
				"second",
				"first",
			]);
			for (const key of forward.values()) expect(key).toBeTypeOf("string");
			for (const [name, key] of backward) expect(key).toBe(forward.get(name));
		});
	});
}

it("keeps branch identities independent of registration order", async () => {
	async function keysFor(order: string[]) {
		const keys: Record<string, string> = {};
		await runWorkflow(
			"wf",
			async (ctx) =>
				ctx.join(
					"parallel",
					Object.fromEntries(
						order.map((name) => [
							name,
							{
								run: async (branch: WorkflowContextInterface) => {
									await branch.step(`prepare-${name}`, async () => {});
									await branch.step("send", async (step) => {
										keys[name] = step.stepKey;
									});
								},
							},
						]),
					),
				),
			undefined,
			newDriver(),
		).result;
		return keys;
	}
	const first = await keysFor(["a", "b"]);
	const second = await keysFor(["b", "a"]);
	for (const key of Object.values(first)) expect(key).toBeTypeOf("string");
	expect(first.a).not.toBe(first.b);
	expect(second).toEqual(first);
});
