# NEXUS CHESS

Chess in the browser: play against the engine or challenge another player.

## Included
- Legal chess rules powered by chess.js (castling, en passant, promotion, checkmate, stalemate, repetition and draw rules).
- Realtime WebSocket server with random matchmaking, private room codes, server-side move validation, clocks, increment, resignation, draw offers and disconnect handling.
- Responsive browser client and Stockfish worker integration.

## Run locally
```sh
npm install
npm start
```
Open `http://localhost:3001` after serving the static client (or configure the client WebSocket URL to the server).

## Deploy
Deploy the Node service to Railway from this repository. Set `PORT` automatically (Railway does this). Configure the Vercel frontend's `VITE_WS_URL`/client WebSocket endpoint to the Railway public WSS URL, then deploy the static frontend.

## Important
The server currently keeps active games in memory. For a production service requiring durable recovery across restarts or multiple replicas, add Redis/PostgreSQL persistence and sticky routing before scaling horizontally. TLS/WSS should be terminated by the hosting platform.