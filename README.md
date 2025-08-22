# KeepAlive Game Server

Un server di gioco in Rust dove i giocatori competono per mantenere connessioni attive su porte specifiche.

## Come funziona il gioco

1. Il server apre N porte TCP (configurabile, default 1000)
2. I giocatori si connettono a porte libere
3. Inviando il loro nickname nel formato `nickname\n`
4. Mantengono le connessioni attive il più a lungo possibile
5. Se un giocatore si disconnette, le porte tornano disponibili
6. **Non ci sono limiti**: un giocatore può occupare tutte le 1000 porte se vuole!
7. L'obiettivo è avere il massimo uptime possibile su tutte le porte



## Esempi di utilizzo con netcat


```bash
echo "Player1" | nc 127.0.0.1 10000
```
