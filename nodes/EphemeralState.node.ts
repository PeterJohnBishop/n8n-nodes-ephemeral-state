import {
	IDataObject,
	IExecuteFunctions,
	INodeExecutionData,
	INodeType,
	INodeTypeDescription,
	NodeConnectionTypes,
	NodeOperationError,
} from 'n8n-workflow';

interface CacheEntry {
	value: unknown;
	expiresAt: number;
}

// Module-level store shared across all workflows in the same n8n process
const store = new Map<string, CacheEntry>();
const MAX_ENTRIES = 10_000;

function sweepExpired(now: number): void {
	for (const [compositeKey, entry] of store.entries()) {
		if (entry.expiresAt <= now) {
			store.delete(compositeKey);
		}
	}
}

export class EphemeralState implements INodeType {
	description: INodeTypeDescription = {
		displayName: 'Ephemeral State',
		name: 'ephemeralState',
		icon: 'file:ephemeralState.svg',
		group: ['transform'],
		version: 1,
		subtitle: '={{$parameter["operation"] + ": " + $parameter["key"]}}',
		description: 'Fast in-memory key-value store with automatic TTL expiration',
		defaults: {
			name: 'Ephemeral State',
		},
		inputs: [NodeConnectionTypes.Main],
		outputs: [NodeConnectionTypes.Main],
		properties: [
			{
				displayName: 'Operation',
				name: 'operation',
				type: 'options',
				noDataExpression: true,
				options: [
					{
						name: 'Get',
						value: 'get',
						description: 'Retrieve a stored value if it has not expired',
						action: 'Get a value by key',
					},
					{
						name: 'Set',
						value: 'set',
						description: 'Create or update a value with a time-to-live (TTL) expiration',
						action: 'Set a value with TTL',
					},
					{
						name: 'Consume',
						value: 'consume',
						description: 'Atomically read and immediately delete a one-time value',
						action: 'Consume a one-time value',
					},
					{
						name: 'Delete',
						value: 'delete',
						description: 'Immediately remove a key from memory',
						action: 'Delete a key',
					},
				],
				default: 'get',
			},
			{
				displayName: 'Namespace',
				name: 'namespace',
				type: 'string',
				default: 'default',
				placeholder: 'e.g. qr-tokens, totp-locks',
				description: 'Optional prefix to isolate keys across different workflows without collisions',
			},
			{
				displayName: 'Key',
				name: 'key',
				type: 'string',
				default: '',
				required: true,
				placeholder: 'e.g. {{ $json.query.token }}',
				description: 'Unique identifier for the state entry within the namespace',
			},
			{
				displayName: 'Value Type',
				name: 'valueType',
				type: 'options',
				options: [
					{ name: 'JSON', value: 'json' },
					{ name: 'String', value: 'string' },
				],
				default: 'json',
				displayOptions: {
					show: {
						operation: ['set'],
					},
				},
			},
			{
				displayName: 'Value (JSON)',
				name: 'jsonValue',
				type: 'json',
				default: '{}',
				required: true,
				displayOptions: {
					show: {
						operation: ['set'],
						valueType: ['json'],
					},
				},
				description: 'JSON object, array, or primitive to store',
			},
			{
				displayName: 'Value (String)',
				name: 'stringValue',
				type: 'string',
				default: '',
				required: true,
				displayOptions: {
					show: {
						operation: ['set'],
						valueType: ['string'],
					},
				},
				description: 'Plain text string to store',
			},
			{
				displayName: 'TTL (Seconds)',
				name: 'ttlSeconds',
				type: 'number',
				default: 60,
				required: true,
				typeOptions: {
					minValue: 1,
				},
				displayOptions: {
					show: {
						operation: ['set'],
					},
				},
				description: 'How long in seconds before this entry automatically expires (resets on update)',
			},
			{
				displayName: 'Options',
				name: 'options',
				type: 'collection',
				placeholder: 'Add Option',
				default: {},
				options: [
					{
						displayName: 'Output Field Name',
						name: 'outputField',
						type: 'string',
						default: 'state',
						description: 'Property name on the output JSON item where the result object is attached',
					},
					{
						displayName: 'Include Input Data',
						name: 'includeInput',
						type: 'boolean',
						default: true,
						description: 'Whether to preserve incoming item fields alongside the state output',
					},
					{
						displayName: 'Error on Miss',
						name: 'throwOnMiss',
						type: 'boolean',
						default: false,
						description:
							'Whether to throw a node error instead of returning hit: false when a key is missing or expired',
					},
				],
			},
		],
	};

	async execute(this: IExecuteFunctions): Promise<INodeExecutionData[][]> {
		const items = this.getInputData();
		const returnData: INodeExecutionData[] = [];
		const now = Date.now();

		// Opportunistically sweep expired entries when store approaches capacity
		if (store.size >= MAX_ENTRIES * 0.8) {
			sweepExpired(now);
		}

		for (let i = 0; i < items.length; i++) {
			const operation = this.getNodeParameter('operation', i) as string;
			const namespace = (this.getNodeParameter('namespace', i, 'default') as string).trim() || 'default';
			const key = (this.getNodeParameter('key', i) as string).trim();
			const options = this.getNodeParameter('options', i, {}) as IDataObject;

			const outputField = ((options.outputField as string) || 'state').trim() || 'state';
			const includeInput = options.includeInput !== undefined ? (options.includeInput as boolean) : true;
			const throwOnMiss = (options.throwOnMiss as boolean) || false;

			if (!key) {
				throw new NodeOperationError(this.getNode(), 'Key cannot be empty', { itemIndex: i });
			}

			const compositeKey = `${namespace}:${key}`;
			let resultPayload: IDataObject = {};

			if (operation === 'set') {
				const valueType = this.getNodeParameter('valueType', i) as string;
				const ttlSeconds = this.getNodeParameter('ttlSeconds', i) as number;

				if (!Number.isFinite(ttlSeconds) || ttlSeconds <= 0) {
					throw new NodeOperationError(this.getNode(), 'TTL (Seconds) must be greater than 0', {
						itemIndex: i,
					});
				}

				let storedValue: unknown;
				if (valueType === 'json') {
					const rawJson = this.getNodeParameter('jsonValue', i);
					if (typeof rawJson === 'string') {
						try {
							storedValue = JSON.parse(rawJson);
						} catch (error) {
							throw new NodeOperationError(
								this.getNode(),
								`Invalid JSON provided in Value (JSON): ${(error as Error).message}`,
								{ itemIndex: i },
							);
						}
					} else {
						storedValue = rawJson;
					}
				} else {
					storedValue = this.getNodeParameter('stringValue', i) as string;
				}

				const existing = store.get(compositeKey);
				const isNewOrExpired = existing === undefined || existing.expiresAt <= now;

				if (isNewOrExpired && store.size >= MAX_ENTRIES) {
					sweepExpired(now);
					if (store.size >= MAX_ENTRIES) {
						throw new NodeOperationError(
							this.getNode(),
							`Ephemeral state store reached max capacity (${MAX_ENTRIES} entries)`,
							{ itemIndex: i },
						);
					}
				}

				const expiresAt = now + ttlSeconds * 1000;
				store.set(compositeKey, { value: storedValue, expiresAt });

				resultPayload = {
					operation: 'set',
					namespace,
					key,
					created: isNewOrExpired,
					ttlSeconds,
					expiresAt: new Date(expiresAt).toISOString(),
				};
			} else if (operation === 'get' || operation === 'consume') {
				const entry = store.get(compositeKey);
				const isHit = entry !== undefined && entry.expiresAt > now;

				// Delete immediately if expired or if Consume was requested
				if (entry && (!isHit || operation === 'consume')) {
					store.delete(compositeKey);
				}

				if (!isHit && throwOnMiss) {
					throw new NodeOperationError(
						this.getNode(),
						`Key "${key}" in namespace "${namespace}" was not found or has expired`,
						{ itemIndex: i },
					);
				}

				resultPayload = {
					operation,
					namespace,
					key,
					hit: isHit,
					value: isHit ? (entry.value as IDataObject) : null,
					remainingTtlMs: isHit ? entry.expiresAt - now : 0,
				};
			} else if (operation === 'delete') {
				const existing = store.get(compositeKey);
				const wasAlive = existing !== undefined && existing.expiresAt > now;
				store.delete(compositeKey);

				resultPayload = {
					operation: 'delete',
					namespace,
					key,
					deleted: wasAlive,
				};
			}

			const baseJson: IDataObject = includeInput ? { ...items[i].json } : {};
			baseJson[outputField] = resultPayload;

			returnData.push({
				json: baseJson,
				pairedItem: { item: i },
			});
		}

		return [returnData];
	}
}
