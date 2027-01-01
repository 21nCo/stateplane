import { engineScenarios, type ConformanceScenario } from '../conformance.js';
import { queryScenarios } from './queries.js';
import { recordScenarios } from './records.js';
export * from './queries.js';

/** Everything a store must pass. Register each with runScenario. */
export const conformanceScenarios: readonly ConformanceScenario[] = [...engineScenarios, ...recordScenarios, ...queryScenarios];
