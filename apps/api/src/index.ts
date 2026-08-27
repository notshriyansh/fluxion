import { Hono } from 'hono';

type Bindings = {
	EVENTS_QUEUE: Queue;
};

const app = new Hono<{ Bindings: Bindings }>();

app.get('/health', (c) => {
	return c.json({
		status: 'ok',
	});
});

app.post('/v1/events', async (c) => {
	const body = await c.req.json();

	await c.env.EVENTS_QUEUE.send(body);

	return c.json(
		{
			status: 'accepted',
		},
		202,
	);
});

export default app;
