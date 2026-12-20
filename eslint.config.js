import { defineConfig, globalIgnores } from "eslint/config";
import { fixupPluginRules } from "@eslint/compat";
import globals from "globals";
import tseslint from "typescript-eslint";

import sortDestructureKeys from "eslint-plugin-sort-destructure-keys";
import sortExports from "eslint-plugin-sort-exports";
import stylisticTs from "@stylistic/eslint-plugin-ts";

export default defineConfig([
	globalIgnores(["build/**", "dist/**"]),
	...tseslint.configs.recommended,
	{
		files: ["**/*.{js,mjs,cjs,ts}"],
		languageOptions: {
			globals: globals.node,
		},
		plugins: {
			"@sort-destructure-keys": sortDestructureKeys,
			// sort-exports@0.9.1 (latest) still calls context.getSourceCode(), removed in ESLint 10
			"@sort-exports": fixupPluginRules(sortExports),
			"@stylistic/ts": stylisticTs,
		},
		rules: {
			"@sort-destructure-keys/sort-destructure-keys": ["error", { caseSensitive: true }],
			"@sort-exports/sort-exports": ["error", { sortDir: "asc", sortExportKindFirst: "type" }],
			"@stylistic/ts/member-delimiter-style": "error",
			"comma-dangle": ["error", "always-multiline"],
			"no-console": "error",
			"no-multiple-empty-lines": ["error", { max: 1, maxEOF: 0 }],
			"quotes": ["error", "double"],
			semi: ["error", "always"],
			"sort-imports": ["error", {
				"allowSeparatedGroups": true,
				"ignoreCase": false,
				"ignoreDeclarationSort": false,
				"ignoreMemberSort": false,
				"memberSyntaxSortOrder": ["none", "all", "multiple", "single"],
			}],
			"sort-keys": ["error", "asc", { allowLineSeparatedGroups: true }],
		},
	},
]);
