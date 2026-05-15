const {
    userClient,
    courseClient,
    inscriptionClient,
    grpcCall,
  } = require("./grpcClients");
  
  const resolvers = {
    Query: {
      users: async () => {
        const response = await grpcCall(userClient, "listUsers", {});
        return response.users;
      },
  
      user: async (_, { id }) => {
        const response = await grpcCall(userClient, "getUser", { id });
        return response.user;
      },
  
      courses: async () => {
        const response = await grpcCall(courseClient, "listCourses", {});
        return response.courses;
      },
  
      course: async (_, { id }) => {
        const response = await grpcCall(courseClient, "getCourse", { id });
        return response.course;
      },
  
      searchCourses: async (_, { keyword }) => {
        const response = await grpcCall(courseClient, "searchCourses", {
          keyword,
        });
        return response.courses;
      },
  
      inscription: async (_, { id }) => {
        const response = await grpcCall(inscriptionClient, "getInscription", {
          id,
        });
        return response.inscription;
      },
  
      inscriptionsByUser: async (_, { userId }) => {
        const response = await grpcCall(
          inscriptionClient,
          "listInscriptionsByUser",
          { userId }
        );
        return response.inscriptions;
      },
    },
  
    Mutation: {
      createUser: async (_, args) => {
        const response = await grpcCall(userClient, "createUser", args);
        return response.user;
      },
  
      updateUser: async (_, args) => {
        const response = await grpcCall(userClient, "updateUser", args);
        return response.user;
      },
  
      deleteUser: async (_, { id }) => {
        const response = await grpcCall(userClient, "deleteUser", { id });
        return response.success;
      },
  
      createCourse: async (_, args) => {
        const response = await grpcCall(courseClient, "createCourse", args);
        return response.course;
      },
  
      updateCourse: async (_, args) => {
        const response = await grpcCall(courseClient, "updateCourse", args);
        return response.course;
      },
  
      deleteCourse: async (_, { id }) => {
        const response = await grpcCall(courseClient, "deleteCourse", { id });
        return response.success;
      },
  
      createInscription: async (_, args) => {
        const response = await grpcCall(
          inscriptionClient,
          "createInscription",
          args
        );
        return response.inscription;
      },
  
      completeLesson: async (_, args) => {
        const response = await grpcCall(inscriptionClient, "completeLesson", args);
        return response.inscription;
      },
    },
  };
  
  module.exports = resolvers;