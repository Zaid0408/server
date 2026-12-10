package grpc.server.service;

import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import io.grpc.stub.StreamObserver;
import io.grpc.Status;
import io.grpc.StatusException;
import net.devh.boot.grpc.server.service.GrpcService;
import grpc.server.proto.*;

import grpc.server.utils.*;

@GrpcService
public class UserService extends UserServiceGrpc.UserServiceImplBase {
    // In-memory storage (simulates database)
    private final Map<String, User> users = new ConcurrentHashMap<>();
    private final Logger log = LoggerFactory.getLogger(UserService.class);
    private final Map<String, List<StreamObserver<WatchUserResponse>>> watchers = new ConcurrentHashMap<>();

    @Override
    public void createUser(CreateUserRequest req, StreamObserver<CreateUserResponse> responseObserver) {

        StatusException validateError = ValidateRequest.validateCreateUserRequest(req);
        if(validateError != null){
            responseObserver.onError(validateError);
            return;
        }
        log.info("CreateUser RPC hit for name: " + req.getName());

        User user = User.newBuilder()
            .setId(UUID.randomUUID().toString())
            .setName(req.getName())
            .setEmail(req.getEmail())
            .build();

        users.put(user.getId(),user);
        log.info("CreateUser created user id: " + user.getId());
        notifyWatchers(user.getId(), user, UserEventType.CREATED);


        CreateUserResponse res= CreateUserResponse.newBuilder()
            .setUser(user)
            .build();

        responseObserver.onNext(res);
        responseObserver.onCompleted();
    }

    @Override
    public void getUser(GetUserRequest req, StreamObserver<GetUserResponse> responseObserver) {
        if(req.getId() == null || req.getId().isEmpty()) {
            responseObserver.onError(Status.INVALID_ARGUMENT.withDescription("User ID is required").asException());
            return;
        }
        String userId = req.getId();
        log.info("GetUser RPC hit for user id: " + userId);
        User user= users.get(userId);

        if(user==null){
            responseObserver.onError(Status.NOT_FOUND.withDescription("User not found").asException());
            return;
        }

        GetUserResponse res= GetUserResponse.newBuilder().setUser(user).build();
        responseObserver.onNext(res);
        responseObserver.onCompleted();
    }

    @Override
    public void listUsers(ListUsersRequest req, StreamObserver<ListUsersResponse> responseObserver) {
        if(users.isEmpty()){
            responseObserver.onError(Status.NOT_FOUND.withDescription("No users found").asException());
            return;
        }
        log.info("ListUsers RPC hit, user count: " + users.size());
        ListUsersResponse res= ListUsersResponse.newBuilder().addAllUsers(users.values()).build();
        responseObserver.onNext(res);
        responseObserver.onCompleted();
    }

    @Override
    public void updateUser(UpdateUserRequest req, StreamObserver<UpdateUserResponse> responseObserver){
        StatusException validateError = ValidateRequest.validateUpdateUserRequest(req);
        if(validateError != null){
            responseObserver.onError(validateError);
            return;
        }
        String userId = req.getId();
        log.info("UpdateUser RPC hit for user id: " + userId);
        User user= users.get(userId);
        if(user==null){
            responseObserver.onError(Status.NOT_FOUND.withDescription("User not found").asException());
            return;
        }

        User.Builder userBuilder = user.toBuilder();
        if(req.getName() != null && !req.getName().isEmpty()) {
            userBuilder.setName(req.getName());
            
        }
        if(req.getEmail() != null && !req.getEmail().isEmpty()) {
            userBuilder.setEmail(req.getEmail());
        }
        User updatedUser= userBuilder.build();
        users.put(userId,updatedUser);
        notifyWatchers(userId, updatedUser, UserEventType.UPDATED);

        UpdateUserResponse res= UpdateUserResponse.newBuilder().setUser(updatedUser).build();
        responseObserver.onNext(res);
        responseObserver.onCompleted();
    }

    @Override
    public void deleteUser(DeleteUserRequest req, StreamObserver<DeleteUserResponse> responseObserver){
        if(req.getId() == null || req.getId().isEmpty()) {
            responseObserver.onError(Status.INVALID_ARGUMENT.withDescription("User ID is required").asException());
            return;
        }
        String userId = req.getId();
        log.info("DeleteUser RPC hit for user id: " + userId);
        User user= users.get(userId);
        if(user==null){
            responseObserver.onError(Status.NOT_FOUND.withDescription("User not found").asException());
            return;
        }

        boolean success = users.remove(userId) != null;
        notifyWatchers(userId, user, UserEventType.DELETED);
        DeleteUserResponse res= DeleteUserResponse.newBuilder().setSuccess(success).build();
        responseObserver.onNext(res);
        responseObserver.onCompleted();
    }

    @Override
    public void watchUser(WatchUserRequest req, StreamObserver<WatchUserResponse> responseObserver) {
        String userId = req.getId();

        if (userId.isEmpty()) {
            responseObserver.onError(Status.INVALID_ARGUMENT
                    .withDescription("User ID is required")
                    .asException());
            return;
        }

        if (!users.containsKey(userId)) {
            responseObserver.onError(Status.NOT_FOUND
                    .withDescription("User not found")
                    .asException());
            return;
        }
        watchers.computeIfAbsent(userId, id -> new CopyOnWriteArrayList<>()).add(responseObserver);

        log.info("WatchUser stream started for user id: {}", userId);
    }
    private void notifyWatchers(String userId, User user, UserEventType eventType) {
        WatchUserResponse event = WatchUserResponse.newBuilder()
                .setUser(user)
                .setEventType(eventType)
                .build();
    
        List<StreamObserver<WatchUserResponse>> userWatchers = watchers.get(userId);
    
        if (userWatchers != null) {
            userWatchers.forEach(observer -> observer.onNext(event));
        }
    }

    @Override
    public void createBulkUser(CreateBulkUserRequest req, StreamObserver<CreateBulkUserResponse> responseObserver){
        List<Thread> threads = new ArrayList<>();
        System.out.println("Creating bulk users with " + req.getUsersList().size() + " users");
        AtomicReference<StatusException> firstError = new AtomicReference<>(null); // this will store the first error that occurs, if any
        int chunkSize=2;// number of threads = users.size() / chunkSize
        List<User> usersList = new ArrayList<>(req.getUsersList()); // get all users from the request
        for(int i=0;i<usersList.size();i+=chunkSize)
        {
            List<User> chunk = usersList.subList(i, Math.min(i + chunkSize, usersList.size())); // get a chunk of users these chunks will be processed by different threads
            // one chunk will be processed by one thread
            Runnable task= () ->{ // create a task for each chunk, one thread here will process one chunk
                for(User user : chunk) 
                {
                    // Stop early if another thread already hit an error
                    if (firstError.get() != null) {
                        return; // if another thread already hit an error, stop the current thread
                    }
                    CreateUserRequest createUserRequest = CreateUserRequest.newBuilder().setName(user.getName()).setEmail(user.getEmail()).build();
                    StatusException validateError = ValidateRequest.validateCreateUserRequest(createUserRequest);
                    if (validateError != null) {
                        // Atomically record the error ONLY if no other thread has recorded one yet
                        firstError.compareAndSet(null, validateError);
                        return;
                    }
    
                    // Double-check before mutating shared state in case another thread just failed
                    if (firstError.get() != null) {
                        return;
                    }
                    User newUser = User.newBuilder().setId(UUID.randomUUID().toString()).setName(user.getName()).setEmail(user.getEmail()).build();
                    users.put(newUser.getId(),newUser);
                    notifyWatchers(newUser.getId(), newUser, UserEventType.CREATED);

                    System.out.println("Created user for: " + newUser.getName());
                }
            };

            Thread thread= new Thread(task);
            thread.start();
            threads.add(thread);
        }
        for(Thread thread : threads)
        {
            try
            {
                thread.join(); // wait for all threads to finish
            }
            catch(InterruptedException e)
            {
                responseObserver.onError(Status.INTERNAL.withDescription("Interrupted while creating bulk users").asException());
                return;
            }
        }
        StatusException error = firstError.get(); // get the error that occurred while validating one of the requests.
        if(error != null){
            responseObserver.onError(error); // if an error occurred, return the error to the client
            return; 
        }

        CreateBulkUserResponse res= CreateBulkUserResponse.newBuilder().build();
        responseObserver.onNext(res);
        responseObserver.onCompleted();
    }
}
