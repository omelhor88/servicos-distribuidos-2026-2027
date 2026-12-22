package uminho.sd;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

/** Servico de registo: associa nomes logicos a enderecos gRPC. */
public class RegistoServer {
    public static void main(String[] args) throws Exception {
        int porto = args.length > 0 ? Integer.parseInt(args[0]) : 50051;
        Server servidor = ServerBuilder.forPort(porto).addService(new RegistoImpl()).build();
        servidor.start();
        System.out.println("[registo] a escuta em localhost:" + porto);
        servidor.awaitTermination();
    }
    static class RegistoImpl extends RegistoGrpc.RegistoImplBase {
        private final Lock lock = new ReentrantLock();
        private final Map<String,String> servicos = new LinkedHashMap<>();
        @Override public void registar(RegistarRequest p, StreamObserver<RegistarReply> r) {
            boolean ok = !p.getNome().isBlank() && !p.getEndereco().isBlank();
            if (ok) { lock.lock(); try { servicos.put(p.getNome(),p.getEndereco()); } finally { lock.unlock(); } }
            r.onNext(RegistarReply.newBuilder().setSucesso(ok).setMensagem(ok?"Servico registado":"Nome/endereco invalido").build());
            r.onCompleted();
        }
        @Override public void resolver(ResolverRequest p, StreamObserver<ResolverReply> r) {
            String endereco;
            lock.lock(); try { endereco=servicos.get(p.getNome()); } finally { lock.unlock(); }
            r.onNext(ResolverReply.newBuilder().setEncontrado(endereco!=null).setEndereco(endereco==null?"":endereco).build());
            r.onCompleted();
        }
        @Override public void listar(ListarRequest p, StreamObserver<ListarReply> r) {
            ListarReply.Builder b=ListarReply.newBuilder();
            lock.lock(); try { servicos.forEach((n,e)->b.addServicos(ServicoInfo.newBuilder().setNome(n).setEndereco(e))); }
            finally { lock.unlock(); }
            r.onNext(b.build()); r.onCompleted();
        }
    }
}