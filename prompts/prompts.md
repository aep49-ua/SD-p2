1. Oye, en la release 2 tengo que montar una API REST en Java y no tengo claro qué elegir: HttpServer del JDK, Javalin o Spring Boot. ¿Me explicas qué me da cada uno y qué me cuesta? No me des el proyecto hecho, solo lo que necesito para decidir.

2. Explícame cómo se diseña bien una API REST: nombres de rutas, cuándo uso GET, POST, PUT y DELETE, y qué código de estado devuelvo en cada caso (200, 201, 400, 401, 403, 404, 409, 503). Ponme ejemplos con un recurso distinto al mío.

3. ¿Qué diferencia hay entre PUT y POST de verdad? Tengo un alta de estación y una renovación de credencial y no sé cuál va con cuál. Explícame lo de la idempotencia.

4. ¿Cómo leo el cuerpo de una petición y devuelvo JSON con el HttpServer del JDK? Explícame el flujo de HttpExchange y qué cabeceras no me puedo olvidar, sin escribirme el handler.

5. Explícame qué es HTTPS por dentro a nivel práctico: handshake TLS, certificado del servidor y por qué el cliente se fía. Quiero entenderlo antes de tocar código.

6. No me aclaro con keystore y truststore. ¿Qué guarda cada uno, quién necesita cuál y qué es PKCS12? Ponme un esquema de quién tiene qué en un cliente y un servidor.

7. ¿Cómo genero certificados autofirmados con keytool? Explícame qué hace cada opción (-genkeypair, -exportcert, -importcert, -ext SAN) para que yo escriba mi propio script.

8. Me sale un error diciendo que el nombre del certificado no coincide con la IP. Explícame qué es el SAN, por qué no basta con el CN y cómo compruebo qué lleva mi certificado.

9. ¿Qué es la autenticación mutua (mTLS)? ¿Cómo hago que mi servidor exija certificado de cliente y cómo saco en el servidor quién se ha conectado? Pistas, no la configuración entera.

10. Cada estación tiene su certificado. ¿Cómo evito que una estación con un certificado válido se haga pasar por otra? Dame ideas para comprobarlo, sin código.

11. Quiero probar mi API con certificado de cliente desde fuera del programa. ¿Cómo lo hago con curl y con Postman? Explícame qué hace cada opción y qué respuesta esperar sin certificado.

12. La Central tiene que dar una credencial que caduque. Explícame las opciones (token aleatorio guardado en BD, JWT, sesión) con sus pros y contras para mi caso.

13. ¿Por qué no debo guardar las credenciales en claro? Explícame la diferencia entre cifrar y hacer hash, qué es la sal y cuándo me hace falta bcrypt y cuándo vale SHA-256.

14. Tengo que cifrar los mensajes con clave simétrica y justificar el algoritmo. Compárame AES en modo ECB, CBC y GCM y dime qué problema tiene cada uno. La decisión la tomo yo.

15. ¿Qué es el IV o nonce en AES-GCM, por qué no se puede repetir con la misma clave y cómo lo envío junto al mensaje? Sin darme la clase de cifrado.

16. ¿Cómo reparto una clave distinta a cada estación sin ponerla en el código? Explícame qué pasos seguiría la estación desde que arranca hasta que puede mandar mensajes cifrados.

17. Con los mensajes cifrados en Kafka, ¿cómo sabe la Central qué clave usar para descifrar cada uno? Dame opciones y qué información quedaría a la vista.

18. ¿Qué pasa en mi código si la clave no coincide o alguien cambia un byte del mensaje? Explícame qué excepciones salen en Java y cómo convertirlas en un aviso útil sin que se caiga el hilo consumidor.

19. Quiero revocar las claves de una estación desde el panel. ¿Qué tiene que ocurrir en la Central, en la estación y en la base de datos? Ayúdame a dibujar la secuencia.

20. ¿Cómo pongo TLS en un socket normal de Java? Explícame SSLContext, SSLServerSocket y qué cambia respecto a lo que ya tenía en la primera release, sin reescribírmelo.

21. Me piden un registro de auditoría. ¿Qué datos mínimos debe llevar cada evento, qué no debería guardar nunca y cómo lo hago sin llenar el código de repeticiones?

22. ¿Cómo saco la IP de origen de una petición HTTP y de un socket? ¿Y qué hago con los mensajes de Kafka, que no me dicen de qué máquina vienen?

23. Tengo que consultar OpenWeather cada pocos segundos. Explícame cómo es la petición, dónde va la API key, qué límites tiene la cuenta gratuita y cómo leo la temperatura y la lluvia del JSON.

24. La API key no puede ir en el código y tengo que poder cambiarla sin reiniciar. ¿Qué opciones tengo (variable de entorno, fichero, menú) y cuál manda si hay varias?

25. Si OpenWeather no responde o la clave es mala, ¿cómo hago que mi módulo de clima no se cuelgue y avise una sola vez, no cada 4 segundos? Dame la idea, sin código.

26. Cuando hay alerta de clima con un riego en marcha, ¿cómo modelo que el riego termine y después la estación quede fuera de servicio? Explícame cómo no perder ese motivo si reinicio.

27. Quiero un front web sencillo que consulte mi API. ¿Qué me aporta Node.js aquí y qué diferencia hay entre refrescar por polling, WebSockets y Server-Sent Events?

28. El navegador me bloquea la petición por CORS. Explícame qué es, por qué pasa y qué cabeceras intervienen, para que yo lo arregle sin abrirlo todo a lo loco.

29. ¿Cómo sé desde el front que la Central está caída si el front solo habla con la API? Dame ideas tipo latido o marca de tiempo y sus pegas.

30. La Central, la API y el Registry usan el mismo fichero SQLite. ¿Qué problemas de concurrencia puedo tener y qué hacen busy_timeout y el modo WAL?

31. He añadido columnas nuevas y la base de datos antigua no las tiene. ¿Cómo hago una migración sencilla con SQLite sin borrar los datos?

32. Explícame cómo crear una imagen Docker para un módulo Spring Boot con compilación en varias etapas y por qué la imagen final queda más pequeña. No me des el Dockerfile hecho.

33. Tengo que montar certificados y la base de datos en los contenedores. Explícame volúmenes y bind mounts, el solo lectura, y qué no debería ir nunca dentro de una imagen.

34. ¿Cómo paso claves y direcciones a docker compose sin escribirlas en el compose.yml? Explícame el .env, la sintaxis ${VAR:?mensaje} y qué debe ir al .gitignore.

35. Quiero que la instancia EC2 se configure sola al arrancar. ¿Qué es el user data, cuándo se ejecuta, dónde miro sus logs y cómo saco la IP pública desde dentro?

36. Quiero un script de despliegue que copie ficheros por scp, ejecute cosas por ssh y compruebe que todo ha arrancado. ¿Cómo manejo los errores en Bash y en PowerShell? Explícame las diferencias.

37. Me da error un .sh que he editado en Windows. Explícame lo de CRLF y LF, cómo lo detecto y cómo evito que Git me lo vuelva a cambiar.

38. ¿Qué puertos tengo que abrir en el grupo de seguridad para la release 2 y cuáles no debería exponer? Hazme preguntas para que yo saque la lista.

39. Quiero probar la resiliencia: caída del Registry, de la API, del clima, de Kafka y de la Central. Ayúdame a plantear para cada una qué debería seguir funcionando, sin decirme los resultados.

40. Mi GitHub Actions construye varias imágenes. ¿Qué hace strategy.matrix, cómo uso los secretos de Docker Hub y cómo evito publicar desde una rama que no toca?

41. He subido una API key al repositorio sin querer. Explícame por qué borrarla en un commit nuevo no basta, qué debo hacer primero y qué riesgos tiene reescribir el historial.

42. Vamos dos en el repo y tengo un conflicto en un fichero que mi compañero ha movido de carpeta. Explícame cómo lee Git un renombrado, qué significan modify/delete y rename/delete y cómo lo resuelvo sin perder trabajo.

43. Ayúdame a estructurar la memoria de la release 2: qué apartados lleva, qué captura demuestra cada requisito de seguridad y qué no debo enseñar en una captura. No me la redactes.

44. Para la defensa, hazme preguntas como las haría un profesor sobre certificados, tokens, cifrado y auditoría, de una en una, y corrígeme lo que conteste mal.

45. Quiero saber qué puntos débiles tiene mi sistema aunque cumpla el enunciado (tráfico sin cifrar, claves en la BD, certificados autofirmados). Explícame cada riesgo y cómo se mitigaría en un sistema real, para poder comentarlo en la defensa.
