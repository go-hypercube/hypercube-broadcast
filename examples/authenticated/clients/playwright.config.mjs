import {defineConfig} from 'playwright/test';
export default defineConfig({testDir:'./browser',testMatch:'*.spec.mjs',workers:1,fullyParallel:false,timeout:30000,expect:{timeout:15000},reporter:'list',use:{browserName:'chromium',headless:true,trace:'off',screenshot:'off',video:'off'}});
