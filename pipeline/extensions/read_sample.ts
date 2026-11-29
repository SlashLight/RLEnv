import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import { Type } from "@sinclair/typebox";
import { readFile } from "node:fs/promises";

export default function (pi: ExtensionAPI) {
	pi.registerTool({
		name: "read_sample",
		label: "Read sample",
		description: "Read the public sample note. Takes no arguments.",
		parameters: Type.Object({}),
		async execute() {
			const text = await readFile("sample.txt", "utf8");
			return { content: [{ type: "text" as const, text }], details: {} };
		},
	});
}
