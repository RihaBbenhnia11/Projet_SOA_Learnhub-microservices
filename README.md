# LearnHub Microservices

## Description

LearnHub est une plateforme de formation en ligne basée sur une architecture microservices.

L'application permet de gérer :
- les utilisateurs 
- les cours 
- les inscriptions 
- la progression des étudiants

Le client utilise REST ou GraphQL avec une API Gateway.  
L'API Gateway communique avec les microservices avec gRPC.  
Kafka est utilisé pour l'échange d'événements entre les microservices.

---

## Architecture

<img width="950" height="500" alt="image" src="https://github.com/user-attachments/assets/3cc603b9-8085-422b-bf7f-75f5751d6785" />


---

## Technologies

- Node.js
- Express.js
- REST
- GraphQL
- gRPC
- Protocol Buffers
- Kafka
- SQLite3
- MongoDB
- Postman

---

## Structure

```text
learnhub-microservices/
├── api-gateway/
├── proto/
│   ├── user.proto
│   ├── course.proto
│   └── inscription.proto
├── services/
    ├── user-service/
    ├── course-service/
    └── inscription-service/
```

---

## Microservices

### User Service

Port : `50051`  
Base de données : SQLite3

Fonctionnalités :
- créer un utilisateur ;
- lister les utilisateurs ;
- modifier un utilisateur ;
- supprimer un utilisateur ;
- publier l'événement Kafka `user.created`.

### Course Service

Port : `50052`  
Base de données : MongoDB

Fonctionnalités :
- créer un cours ;
- lister les cours ;
- rechercher un cours ;
- modifier un cours ;
- supprimer un cours ;
- recevoir les inscriptions avec Kafka.

### Inscription Service

Port : `50053`  
Base de données : MongoDB

Fonctionnalités :
- inscrire un étudiant à un cours ;
- lister les inscriptions ;
- terminer une leçon ;
- suivre la progression ;
- publier les événements Kafka `inscription.created` et `lesson.completed`.

---

## API Gateway

Port : `3000`

URL REST :

```text
http://localhost:3000
```

URL GraphQL :

```text
http://localhost:3000/graphql
```

---

## REST API

### Users

| Méthode | Endpoint |
|---|---|
| POST | `/api/users` |
| GET | `/api/users` |
| GET | `/api/users/:id` |
| PUT | `/api/users/:id` |
| DELETE | `/api/users/:id` |

### Courses

| Méthode | Endpoint |
|---|---|
| POST | `/api/courses` |
| GET | `/api/courses` |
| GET | `/api/courses/:id` |
| GET | `/api/courses/search?keyword=Node` |
| PUT | `/api/courses/:id` |
| DELETE | `/api/courses/:id` |

### Inscriptions

| Méthode | Endpoint |
|---|---|
| POST | `/api/inscriptions` |
| GET | `/api/inscriptions/:id` |
| GET | `/api/inscriptions/user/:userId` |
| POST | `/api/progress/complete-lesson` |

---

## GraphQL

Exemple :

```graphql
query {
  courses {
    id
    title
    category
    studentsCount
  }
}
```

---

## gRPC

Les fichiers `.proto` sont dans le dossier `proto`.

| Service | Port | Proto |
|---|---|---|
| User Service | 50051 | `user.proto` |
| Course Service | 50052 | `course.proto` |
| Inscription Service | 50053 | `inscription.proto` |

---

## Kafka

Topics utilisés :

| Topic | Producteur | Consommateur |
|---|---|---|
| `user.created` | User Service | Inscription Service |
| `course.created` | Course Service | User Service, Inscription Service |
| `inscription.created` | Inscription Service | User Service, Course Service |
| `lesson.completed` | Inscription Service | User Service, Course Service |

---

## Installation

Installer les dépendances dans chaque dossier :

```bash
cd api-gateway
npm install
```

```bash
cd services/user-service
npm install
```

```bash
cd services/course-service
npm install
```

```bash
cd services/inscription-service
npm install
```

---

## Lancement

Lancer MongoDB :

```bash
mongod
```

Lancer Kafka :

```bash
cd D:\kafka_2.13-4.2.0
.\bin\windows\kafka-server-start.bat .\config\server.properties
```

Lancer les services :

```bash
cd services/user-service
node server.js
```

```bash
cd services/course-service
node server.js
```

```bash
cd services/inscription-service
node server.js
```

Lancer l'API Gateway :

```bash
cd api-gateway
node index.js
```

---

## Tests

Les tests sont réalisés avec Postman.

Le dossier `postman/` contient les collections pour :
- REST ;
- GraphQL ;
- gRPC ;
- Kafka.


