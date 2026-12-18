import { setup, workflow } from "@rivet-dev/workflows";

export const notification = workflow({
	run: async (ctx) => {
		await ctx.step("send-notification", async (step) => {
			const response = await fetch("https://api.example.com/notifications", {
				method: "POST",
				headers: {
					"Content-Type": "application/json",
					"Idempotency-Key": step.stepKey,
				},
				body: JSON.stringify({ message: "Hello" }),
			});
			if (!response.ok) {
				throw new Error(`Notification failed: ${response.status}`);
			}
		});
	},
});

export const registry = setup({ use: { notification } });
