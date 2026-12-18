import { describe, expect, it } from "vitest";
import {
	appendName,
	createEntry,
	createStorage,
	type Location,
	locationToKey,
	setEntry,
} from "../src/index.js";
import { getChildEntries, namedLocationToKey } from "../src/location.js";

describe("location keys", () => {
	it("keeps named components distinct from structural syntax and empty paths", () => {
		const storage = createStorage();
		const names = [
			"",
			"/",
			"//",
			"%",
			"%2F",
			"%7E",
			"%00",
			"~0",
			"a",
			"a/b",
			"b",
			"\0",
			"\ud800",
			"हिंदी",
		];
		const paths: Location[] = [[]];
		for (const a of names) {
			const parent = appendName(storage, [], a);
			paths.push(parent);
			for (const b of names) {
				paths.push(appendName(storage, parent, b));
			}
		}
		const loop = appendName(storage, [], "loop");
		paths.push([...loop, { loop: loop[0] as number, iteration: 0 }]);
		paths.push(appendName(storage, loop, "~0"));
		const keys = paths.map((location) => locationToKey(storage, location));
		expect(new Set(keys).size).toBe(paths.length);
	});

	it("preserves ordinary names and canonical loop keys", () => {
		const storage = createStorage();
		const location = appendName(storage, [], "loop");
		const iteration = [
			...location,
			{ loop: location[0] as number, iteration: 2 },
		];
		expect(locationToKey(storage, [])).toBe("");
		expect(locationToKey(storage, appendName(storage, iteration, "work"))).toBe(
			"loop/~2/work",
		);
	});

	it("computes candidate keys without registering rejected names", () => {
		const storage = createStorage();
		const parent = appendName(storage, [], "scope/~0%");
		for (const location of [[], parent]) {
			for (const name of ["", "a/b", "%", "~0"]) {
				const registryBefore = [...storage.nameRegistry];
				const key = namedLocationToKey(storage, location, name);
				expect(storage.nameRegistry).toEqual(registryBefore);
				expect(key).toBe(
					locationToKey(storage, appendName(storage, location, name)),
				);
			}
		}
	});

	it("distinguishes loop markers with different loop identities", () => {
		const storage = createStorage();
		storage.nameRegistry = ["first", "second"];
		const locations: Location[] = [
			[{ loop: 0, iteration: 0 }],
			[{ loop: 1, iteration: 0 }],
			[0, { loop: 0, iteration: 0 }],
			[0, { loop: 1, iteration: 0 }],
		];
		expect(
			new Set(locations.map((location) => locationToKey(storage, location)))
				.size,
		).toBe(locations.length);
	});

	it("selects children by structural boundaries rather than name delimiters", () => {
		const storage = createStorage();
		const parent = appendName(storage, [], "a");
		const child = appendName(storage, parent, "b");
		const flat = appendName(storage, [], "a/b");
		const empty = appendName(storage, [], "");
		for (const location of [parent, child, flat, empty]) {
			setEntry(
				storage,
				location,
				createEntry(location, { type: "step", data: {} }),
			);
		}
		expect([...getChildEntries(storage, parent).values()]).toEqual([
			parent,
			child,
		]);
		expect([...getChildEntries(storage, empty).values()]).toEqual([empty]);
		expect(getChildEntries(storage, []).size).toBe(4);
	});
});
