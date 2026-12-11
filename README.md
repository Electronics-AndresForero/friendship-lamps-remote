# Friendship Lamp: remote

Send light to your friend's lamp from anywhere: a phone page that talks to the lamps' MQTT broker over a secure WebSocket.

**Open it:** https://electronics-andresforero.github.io/friendship-lamps-remote/

## Set-up (once per phone)
1. In your broker's console (EMQX Cloud: *Access Control → Authentication*), create a **separate user for this phone**. Don't reuse a lamp's login.
2. Open the page, fill in your name, your friend's name, which lamp is yours (A or B), the pair key, the broker address, its **WebSocket over TLS** port (EMQX: 8084) and the phone's user/password. Tap **Connect**.
3. Add it to the home screen. Then use ⚙ → **Copy a link for your friend**: the link fills everything in for them except the password, which you send separately.

## What it does
- Publishes, as your lamp, the same retained message a touch on the lamp sends (`flamp/<pairKey>/msg/<A|B>`, `{"type","c","t"}`), so your friend's lamp reacts exactly as if you had touched yours.
- Shows your friend's light, whether their lamp is on, and offers **Reply** while their light is still showing.
- "Sent ✓" only appears once the broker has acknowledged the message.

## Privacy and security
- Everything you type stays in this browser's `localStorage`. The page has no server: it's static files, and the only connection it opens is to your broker (`wss://<host>:<port>/mqtt`). A Content-Security-Policy blocks everything else.
- The `#join=` invite link carries the pair key, broker address and port but never a password. The part after `#` is not sent to the web server.
- Anyone using this page needs a broker login, so the public page alone gives nobody access to your lamps.
- Your own lamp at home isn't told about a light sent from here (the lamps only listen to each other).

## Files
`index.html`, `app.js`, `style.css`, the icon and manifest, and `vendor/mqtt-5.17.0.min.js` ([MQTT.js](https://github.com/mqttjs/MQTT.js) 5.17.0, MIT, sha256 `75edc7f9be6a86d5ed6e6dcb76037df682b289fa5db2cd2d927a61608f95b546`), vendored so no CDN runs on the page.

This folder is published from the private firmware repo, where it is developed and tested (`tools/remote_test.py`). MIT licence.
