package lab.grpc;

import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.util.NoSuchElementException;
import java.util.concurrent.Callable;

final class Replies {
    static <T> void send(StreamObserver<T> reply, Callable<T> operation) {
        try {
            T result = operation.call();
            if (result == null) throw new NoSuchElementException("Row not found");
            reply.onNext(result);
            reply.onCompleted();
        } catch (lab.application.TableRepository.DuplicateTable error) {
            reply.onError(Status.ALREADY_EXISTS.withDescription(error.getMessage()).asRuntimeException());
        } catch (IllegalArgumentException error) {
            reply.onError(Status.INVALID_ARGUMENT.withDescription(error.getMessage()).asRuntimeException());
        } catch (NoSuchElementException error) {
            reply.onError(Status.NOT_FOUND.withDescription(error.getMessage()).asRuntimeException());
        } catch (Exception error) {
            error.printStackTrace();
            reply.onError(Status.INTERNAL.asRuntimeException());
        }
    }
}
