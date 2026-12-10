package grpc.server.client;

import java.io.InputStream;
import java.util.Properties;
import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import grpc.server.proto.*;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;

public class UserClient {
    
    public static void main(String[] args) throws Exception {
        Properties properties = new Properties();
        try (InputStream input = UserClient.class.getClassLoader().getResourceAsStream("application.properties")) {
            properties.load(input);
        }

        boolean minikube = Boolean.parseBoolean(properties.getProperty("minikube.server.enabled"));
        System.out.println("Minikube Connection enabled: " + minikube);
        String host = minikube ? properties.getProperty("minikube.server.host"): properties.getProperty("grpc.server.host");

        int port = Integer.parseInt(minikube ? properties.getProperty("minikube.server.port"): properties.getProperty("grpc.server.port"));
        System.out.println("Connecting to " + host + ":" + port);

        ManagedChannel channel = ManagedChannelBuilder
                .forAddress(host, port)
                .usePlaintext()
                .build();
        
        UserServiceGrpc.UserServiceBlockingStub stub = UserServiceGrpc.newBlockingStub(channel);
        UserServiceGrpc.UserServiceStub asyncStub = UserServiceGrpc.newStub(channel);
        
        try {
            // Test 1: Create Users
            System.out.println("=== Test 1: Creating Users ===");
            CreateUserResponse user1 = stub.createUser(
                CreateUserRequest.newBuilder()
                    .setName("Zaid Hasan")
                    .setEmail("zaid@example.com")
                    .build()
            );
            System.out.println("✓ Created: " + user1.getUser().getName() + " (ID: " + user1.getUser().getId() + ")");
            
            CreateUserResponse user2 = stub.createUser(
                CreateUserRequest.newBuilder()
                    .setName("John Doe")
                    .setEmail("john@example.com")
                    .build()
            );
            System.out.println("✓ Created: " + user2.getUser().getName() + " (ID: " + user2.getUser().getId() + ")");
            
            String userId = user1.getUser().getId();
            
            // Test 2: Get User
            System.out.println("\n=== Test 2: Getting User ===");
            GetUserResponse getResponse = stub.getUser(
                GetUserRequest.newBuilder().setId(userId).build()
            );
            System.out.println("✓ Retrieved: " + getResponse.getUser().getName());
            
            // Test 3: List Users
            System.out.println("\n=== Test 3: Listing Users ===");
            ListUsersResponse listResponse = stub.listUsers(
                ListUsersRequest.newBuilder().build()
            );
            System.out.println("✓ Total users: " + listResponse.getUsersCount());
            listResponse.getUsersList().forEach(user -> 
                System.out.println("  - " + user.getName() + " (" + user.getEmail() + ")")
            );

            // Start the stream before the changes. It stays open and prints each event.
            System.out.println("\n=== Test 4: Watching User ===");
            CountDownLatch watchEvents = new CountDownLatch(2);
            asyncStub.watchUser(
                WatchUserRequest.newBuilder().setId(userId).build(),
                new StreamObserver<WatchUserResponse>() {
                    @Override
                    public void onNext(WatchUserResponse event) {
                        System.out.println("✓ Watch event: " + event.getEventType()
                                + " for " + event.getUser().getName());
                        watchEvents.countDown();
                    }

                    @Override
                    public void onError(Throwable t) {
                        System.err.println("❌ Watch error: " + t.getMessage());
                    }

                    @Override
                    public void onCompleted() {
                        System.out.println("✓ Watch stream closed");
                    }
                }
            );
            Thread.sleep(300);
            
            // Test 5: Update User
            System.out.println("\n=== Test 5: Updating User ===");
            UpdateUserResponse updateResponse = stub.updateUser(
                UpdateUserRequest.newBuilder()
                    .setId(userId)
                    .setName("Zaid Hasan (Updated)")
                    .setEmail("zaid.updated@example.com")
                    .build()
            );
            System.out.println("✓ Updated: " + updateResponse.getUser().getName());
            
            // Test 6: Verify Update
            System.out.println("\n=== Test 6: Verifying Update ===");
            GetUserResponse verifyResponse = stub.getUser(
                GetUserRequest.newBuilder().setId(userId).build()
            );
            System.out.println("✓ Verified: " + verifyResponse.getUser().getName() + " - " + verifyResponse.getUser().getEmail());
            
            // Test 7: Delete User
            System.out.println("\n=== Test 7: Deleting User ===");
            DeleteUserResponse deleteResponse = stub.deleteUser(
                DeleteUserRequest.newBuilder().setId(userId).build()
            );
            System.out.println("✓ Deleted: " + deleteResponse.getSuccess());

            if (!watchEvents.await(5, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Timed out waiting for watch events");
            }
            
            // Test 8: Verify Deletion
            System.out.println("\n=== Test 8: Verifying Deletion ===");
            try {
                stub.getUser(GetUserRequest.newBuilder().setId(userId).build());
                System.out.println("✗ User should not exist!");
            } catch (StatusRuntimeException e) {
                System.out.println("✓ User not found (expected): " + e.getStatus().getDescription());
            }
            
            // Test 9: Error Handling
            System.out.println("\n=== Test 9: Testing Validation ===");
            try {
                stub.createUser(
                    CreateUserRequest.newBuilder()
                        .setName("")  // Empty name
                        .setEmail("test@example.com")
                        .build()
                );
                System.out.println("✗ Should have failed validation!");
            } catch (StatusRuntimeException e) {
                System.out.println("✓ Validation error caught: " + e.getStatus().getDescription());
            }

            // Test 10 : Create Bulk users
            System.out.println("\n=== Test 10: Creating Bulk Users ===");
            User[] users= {
                User.newBuilder().setName("Zaid Hasan").setEmail("zaid@example.com").build(),
                User.newBuilder().setName("John Doe").setEmail("john@example.com").build(),
                User.newBuilder().setName("Jane Smith").setEmail("jane@example.com").build(),
                User.newBuilder().setName("Alice Johnson").setEmail("alice@example.com").build(),
                User.newBuilder().setName("Bob Brown").setEmail("bob@example.com").build(),
                User.newBuilder().setName("Charlie Davis").setEmail("charlie@example.com").build(),
                User.newBuilder().setName("David Wilson").setEmail("david@example.com").build(),
                User.newBuilder().setName("Eve Green").setEmail("eve@example.com").build(),
                User.newBuilder().setName("Frank Harris").setEmail("frank@example.com").build(),
                User.newBuilder().setName("Grace Lee").setEmail("grace@example.com").build(),
                User.newBuilder().setName("Henry Martinez").setEmail("henry@example.com").build(),
                User.newBuilder().setName("Ivy Nguyen").setEmail("ivy@example.com").build()
            };
            CreateBulkUserRequest bulkUserRequest= CreateBulkUserRequest.newBuilder()
            .addAllUsers(Arrays.asList(users))
            .build();
            CreateBulkUserResponse bulkResponse = stub.createBulkUser(bulkUserRequest);

            System.out.println("\n🎉 All tests passed!");
        } catch (Exception e) {
            System.err.println("❌ Error: " + e.getMessage());
            e.printStackTrace();
        } finally {
            // shutdown() only starts closing; awaitTermination waits for gRPC NIO/executor threads to die
            channel.shutdown();
            try {
                if (!channel.awaitTermination(5, TimeUnit.SECONDS)) {
                    channel.shutdownNow();
                    channel.awaitTermination(5, TimeUnit.SECONDS);
                }
            } catch (InterruptedException e) {
                channel.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
    }
}