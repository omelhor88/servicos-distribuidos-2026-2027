package uminho.sd;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;
import java.util.concurrent.TimeUnit;

/** Funcoes auxiliares comuns. O unico endereco conhecido por todos e o do registo. */
public final class Util {
    public static final String REGISTO_POR_OMISSAO = "localhost:50051";
    private Util() { }
    public static ManagedChannel canal(String endereco) {
        return ManagedChannelBuilder.forTarget(endereco).usePlaintext().build();
    }
    public static String resolver(String registo, String nome) {
        ManagedChannel canal = canal(registo);
        try {
            ResolverReply r = RegistoGrpc.newBlockingStub(canal).withDeadlineAfter(3, TimeUnit.SECONDS)
                    .resolver(ResolverRequest.newBuilder().setNome(nome).build());
            if (!r.getEncontrado()) throw new IllegalStateException("Servico nao registado: " + nome);
            return r.getEndereco();
        } finally { canal.shutdown(); }
    }
    public static void registar(String registo, String nome, String endereco) {
        ManagedChannel canal = canal(registo);
        try {
            RegistarReply r = RegistoGrpc.newBlockingStub(canal).withDeadlineAfter(3, TimeUnit.SECONDS)
                    .registar(RegistarRequest.newBuilder().setNome(nome).setEndereco(endereco).build());
            if (!r.getSucesso()) throw new IllegalStateException(r.getMensagem());
        } finally { canal.shutdown(); }
    }
    public static String chave(String cantina, String dia, String refeicao) {
        return cantina.trim().toLowerCase() + "|" + dia.trim() + "|" + refeicao.trim().toLowerCase();
    }
    public static void pararCanal(ManagedChannel canal) {
        if (canal != null) {
            canal.shutdown();
            try { canal.awaitTermination(2, TimeUnit.SECONDS); }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }
    }
    public static String mensagemErro(Throwable erro) {
        if (erro instanceof StatusRuntimeException sre) return sre.getStatus().toString();
        return erro.getMessage() == null ? erro.getClass().getSimpleName() : erro.getMessage();
    }
}