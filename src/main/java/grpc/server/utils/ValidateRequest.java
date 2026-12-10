package grpc.server.utils;

import grpc.server.proto.*;
import io.grpc.Status;
import io.grpc.StatusException;


public class ValidateRequest {
    public static StatusException validateCreateUserRequest(CreateUserRequest req)
    {
        if(req.getName() == null || req.getName().isEmpty()) {
            return Status.INVALID_ARGUMENT.withDescription("Name is required").asException();
        }
        if(req.getEmail() == null || req.getEmail().isEmpty()) {
            Status.INVALID_ARGUMENT.withDescription("Email is required").asException();
        }
        if (!EmailValidator.isValid(req.getEmail())) {
            Status.INVALID_ARGUMENT.withDescription("Email is invalid").asException();
        }
        return null;
    }
    public static StatusException validateUpdateUserRequest(UpdateUserRequest req)
    {
        if(req.getId() == null || req.getId().isEmpty()) {
            return Status.INVALID_ARGUMENT.withDescription("User ID is required").asException();
        }
        StatusException validateError = validateCreateUserRequest(CreateUserRequest.newBuilder().setName(req.getName()).setEmail(req.getEmail()).build());
        return validateError;
    }
}
