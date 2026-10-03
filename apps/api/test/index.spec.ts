import { env, createExecutionContext, waitOnExecutionContext } from 'cloudflare:test';
import { describe, it, expect, vi } from 'vitest';
import worker from '../src/index';

const IncomingRequest = Request<unknown, IncomingRequestCfProperties>;

const queueSendResponse = {
	metadata: {
		metrics: {
			backlogCount: 0,
			backlogBytes: 0,
		},
	},
} as QueueSendResponse;

describe('Fluxion API', () => {
	it('responds with health status', async () => {
		const request = new IncomingRequest('http://example.com/health');

		const ctx = createExecutionContext();

		const response = await worker.fetch(request, env, ctx);

		await waitOnExecutionContext(ctx);

		expect(response.status).toBe(200);
		expect(await response.json()).toEqual({
			status: 'ok',
		});
	});

	it('accepts an event and generates an event ID', async () => {
		const send = vi.spyOn(env.EVENTS_QUEUE, 'send').mockResolvedValue(queueSendResponse);

		const request = new IncomingRequest('http://example.com/v1/events', {
			method: 'POST',
			headers: {
				'Content-Type': 'application/json',
			},
			body: JSON.stringify({
				event: 'user.created',
				userId: 'user-123',
			}),
		});

		const ctx = createExecutionContext();

		const response = await worker.fetch(request, env, ctx);

		await waitOnExecutionContext(ctx);

		expect(response.status).toBe(202);

		const body = (await response.json()) as {
			status: string;
			eventId: string;
		};

		expect(body.status).toBe('accepted');
		expect(body.eventId).toMatch(/^evt_/);

		expect(send).toHaveBeenCalledWith({
			id: body.eventId,
			event: 'user.created',
			userId: 'user-123',
		});

		send.mockRestore();
	});

	it('preserves a client-provided event ID', async () => {
		const send = vi.spyOn(env.EVENTS_QUEUE, 'send').mockResolvedValue(queueSendResponse);

		const request = new IncomingRequest('http://example.com/v1/events', {
			method: 'POST',
			headers: {
				'Content-Type': 'application/json',
			},
			body: JSON.stringify({
				id: 'evt_client_123',
				event: 'payment.completed',
				userId: 'user-456',
			}),
		});

		const ctx = createExecutionContext();

		const response = await worker.fetch(request, env, ctx);

		await waitOnExecutionContext(ctx);

		expect(response.status).toBe(202);

		const body = (await response.json()) as {
			status: string;
			eventId: string;
		};

		expect(body).toEqual({
			status: 'accepted',
			eventId: 'evt_client_123',
		});

		expect(send).toHaveBeenCalledWith({
			id: 'evt_client_123',
			event: 'payment.completed',
			userId: 'user-456',
		});

		send.mockRestore();
	});
});
