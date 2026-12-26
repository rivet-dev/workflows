import { beforeEach, describe, expect, it } from "vitest";
import {
	InMemoryDriver,
	runWorkflow,
	type WorkflowContextInterface,
	type WorkflowHistorySnapshot,
} from "../src/testing.js";

const modes = ["yield", "live"] as const;

for (const mode of modes) {
	describe(`Workflow History Updates (${mode})`, { sequential: true }, () => {
		let driver: InMemoryDriver;

		beforeEach(() => {
			driver = new InMemoryDriver();
			driver.latency = 0;
		});

		it("emits history snapshots when entries change", async () => {
			const updates: WorkflowHistorySnapshot[] = [];
			const workflow = async (ctx: WorkflowContextInterface) => {
				await ctx.step("hello", async () => "world");
			};
			const result = await runWorkflow(
				"wf-history-1",
				workflow,
				undefined,
				driver,
				{
					mode,
					onHistoryUpdated: (snapshot) => {
						updates.push(snapshot);
					},
				},
			).result;
			expect(result.state).toBe("completed");
			expect(updates.length).toBeGreaterThan(0);
			const last = updates[updates.length - 1];
			expect(last.entries.some((entry) => entry.kind.type === "step")).toBe(
				true,
			);
			expect(
				Array.from(last.entryMetadata.values()).some(
					(m) => m.status === "completed",
				),
			).toBe(true);
		});

		it("keeps emitted history snapshots immutable as workflow progresses", async () => {
			const updates: WorkflowHistorySnapshot[] = [];
			const serialized: string[] = [];
			const workflow = async (ctx: WorkflowContextInterface) => {
				return await ctx.join("parallel", {
					a: {
						run: async (b) =>
							await b.step("step-a", async () => ({ count: 1 })),
					},
					b: {
						run: async (b) =>
							await b.step("step-b", async () => ({ count: 2 })),
					},
				});
			};
			const result = await runWorkflow(
				"wf-history-immutable",
				workflow,
				undefined,
				driver,
				{
					mode,
					onHistoryUpdated: (snapshot) => {
						updates.push(snapshot);
						serialized.push(JSON.stringify(snapshot.entries));
					},
				},
			).result;
			expect(result.state).toBe("completed");
			expect(updates.length).toBeGreaterThan(1);
			for (let i = 0; i < updates.length; i++) {
				expect(JSON.stringify(updates[i].entries)).toBe(serialized[i]);
			}
		});

		it("prevents observer mutations on snapshots from corrupting live storage", async () => {
			const workflow = async (ctx: WorkflowContextInterface) => {
				return await ctx.step("fetch", async () => ({ ok: true }));
			};
			const result = await runWorkflow(
				"wf-history-isolation",
				workflow,
				undefined,
				driver,
				{
					mode,
					onHistoryUpdated: (snapshot) => {
						for (const entry of snapshot.entries) {
							if (
								entry.kind.type === "step" &&
								entry.kind.data.output &&
								typeof entry.kind.data.output === "object"
							) {
								(entry.kind.data.output as { ok: boolean }).ok = false;
							}
						}
					},
				},
			).result;
			expect(result.state).toBe("completed");
			expect(result.output).toEqual({ ok: true });
		});
	});
}
