import { Hono } from 'hono';

type Bindings = {
	EVENTS_QUEUE: Queue;
};

type EventPayload = {
	id?: string;
	event: string;
	userId: string;
};

const app = new Hono<{ Bindings: Bindings }>();

app.get('/health', (c) => {
	return c.json({
		status: 'ok',
	});
});

app.post('/v1/events', async (c) => {
	const body = await c.req.json<EventPayload>();

	const eventId = body.id ?? `evt_${crypto.randomUUID()}`;

	const event = {
		id: eventId,
		event: body.event,
		userId: body.userId,
	};

	await c.env.EVENTS_QUEUE.send(event);

	return c.json(
		{
			status: 'accepted',
			eventId,
		},
		202,
	);
});

export default app;
