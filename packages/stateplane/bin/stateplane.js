#!/usr/bin/env node
// `npx stateplane`: the Stateplane command line, @stateplane/cli, which this package pins to its own version.
import process from 'node:process';
import { runCli } from '@stateplane/cli';
process.exitCode = await runCli(process.argv.slice(2));
