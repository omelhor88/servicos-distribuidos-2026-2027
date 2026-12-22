package uminho.sd;

import io.grpc.ManagedChannel;
import java.util.concurrent.TimeUnit;

/** Cliente de linha de comandos para administrar e utilizar o sistema. */
public class Cliente {
    public static void main(String[] args) {
        if(args.length<2){ajuda();return;}
        String comando=args[0].toLowerCase(),registo=args[1];
        try{
            switch(comando){
                case "servicos" -> servicos(registo);
                case "criar-conta" -> criarConta(registo,args);
                case "carregar" -> carregar(registo,args);
                case "saldo" -> saldo(registo,args);
                case "ementa" -> ementa(registo,args);
                case "capacidade" -> capacidade(registo,args);
                case "marcar" -> marcar(registo,args);
                case "cancelar" -> cancelar(registo,args);
                case "listar" -> listar(registo,args);
                default -> ajuda();
            }
        }catch(Exception e){System.err.println("Erro: "+Util.mensagemErro(e));}
    }
    private static void criarConta(String reg,String[] a){
        exigir(a,4,"criar-conta <registo> <utilizador> <saldo_centimos>");
        ManagedChannel c=Util.canal(Util.resolver(reg,"contas"));
        try{ContaReply r=ContasGrpc.newBlockingStub(c).criarConta(CriarContaRequest.newBuilder().setUtilizador(a[2]).setSaldoInicialCentimos(Long.parseLong(a[3])).build());
            System.out.println(r.getMensagem()+" | saldo="+euros(r.getSaldoCentimos()));}finally{Util.pararCanal(c);}
    }
    private static void carregar(String reg,String[] a){
        exigir(a,5,"carregar <registo> <utilizador> <valor_centimos> <operacao_id>");
        ManagedChannel c=Util.canal(Util.resolver(reg,"contas"));
        try{ContaReply r=ContasGrpc.newBlockingStub(c).carregar(MovimentoRequest.newBuilder().setUtilizador(a[2]).setValorCentimos(Long.parseLong(a[3])).setOperacaoId(a[4]).build());
            System.out.println(r.getMensagem()+" | saldo="+euros(r.getSaldoCentimos()));}finally{Util.pararCanal(c);}
    }
    private static void saldo(String reg,String[] a){
        exigir(a,3,"saldo <registo> <utilizador>");ManagedChannel c=Util.canal(Util.resolver(reg,"contas"));
        try{ConsultarSaldoReply r=ContasGrpc.newBlockingStub(c).consultarSaldo(ConsultarSaldoRequest.newBuilder().setUtilizador(a[2]).build());
            System.out.println(r.getEncontrada()?"Saldo: "+euros(r.getSaldoCentimos()):"Conta inexistente");}finally{Util.pararCanal(c);}
    }
    private static void ementa(String reg,String[] a){
        exigir(a,6,"ementa <registo> <cantina> <AAAA-MM-DD> <refeicao> <preco_centimos>");ManagedChannel c=Util.canal(Util.resolver(reg,"ementas"));
        try{OperacaoReply r=EmentasGrpc.newBlockingStub(c).adicionarRefeicao(RefeicaoRequest.newBuilder().setCantina(a[2]).setDia(a[3]).setRefeicao(a[4]).setPrecoCentimos(Long.parseLong(a[5])).build());System.out.println(r.getMensagem());}finally{Util.pararCanal(c);}
    }
    private static void capacidade(String reg,String[] a){
        exigir(a,6,"capacidade <registo> <cantina> <AAAA-MM-DD> <refeicao> <lugares>");ManagedChannel c=Util.canal(Util.resolver(reg,"marcacoes"));
        try{OperacaoMarcacaoReply r=MarcacoesGrpc.newBlockingStub(c).definirCapacidade(CapacidadeRequest.newBuilder().setCantina(a[2]).setDia(a[3]).setRefeicao(a[4]).setCapacidade(Integer.parseInt(a[5])).build());System.out.println(r.getMensagem());}finally{Util.pararCanal(c);}
    }
    private static void marcar(String reg,String[] a){
        exigir(a,7,"marcar <registo> <pedido_id> <utilizador> <cantina> <AAAA-MM-DD> <refeicao> [espera_segundos]");
        int espera=a.length>7?Integer.parseInt(a[7]):0;ManagedChannel c=Util.canal(Util.resolver(reg,"marcacoes"));
        try{MarcarReply r=MarcacoesGrpc.newBlockingStub(c).withDeadlineAfter(Math.max(10,espera+8),TimeUnit.SECONDS)
            .marcar(MarcarRequest.newBuilder().setPedidoId(a[2]).setUtilizador(a[3]).setCantina(a[4]).setDia(a[5]).setRefeicao(a[6]).setEsperaSegundos(espera).build());
            System.out.println((r.getSucesso()?"SUCESSO":"NAO CONCLUIDA")+" | "+r.getMensagem()+" | id="+r.getMarcacaoId()+" | estado="+r.getEstado());}finally{Util.pararCanal(c);}
    }
    private static void cancelar(String reg,String[] a){
        exigir(a,3,"cancelar <registo> <marcacao_id>");ManagedChannel c=Util.canal(Util.resolver(reg,"marcacoes"));
        try{OperacaoMarcacaoReply r=MarcacoesGrpc.newBlockingStub(c).cancelar(CancelarRequest.newBuilder().setMarcacaoId(a[2]).setPedidoId("cancelar:"+a[2]).build());System.out.println(r.getMensagem());}finally{Util.pararCanal(c);}
    }
    private static void listar(String reg,String[] a){
        exigir(a,5,"listar <registo> <cantina> <AAAA-MM-DD> <refeicao>");ManagedChannel c=Util.canal(Util.resolver(reg,"marcacoes"));
        try{ListarMarcacoesReply r=MarcacoesGrpc.newBlockingStub(c).listar(ListarMarcacoesRequest.newBuilder().setCantina(a[2]).setDia(a[3]).setRefeicao(a[4]).build());
            System.out.println("Lugares ocupados: "+r.getOcupados()+"/"+r.getCapacidade());
            for(MarcacaoInfo m:r.getMarcacoesList())System.out.println(m.getMarcacaoId()+" | "+m.getUtilizador()+" | "+m.getEstado()+" | "+euros(m.getPrecoCentimos()));
        }finally{Util.pararCanal(c);}
    }
    private static void servicos(String reg){
        ManagedChannel c=Util.canal(reg);try{for(ServicoInfo s:RegistoGrpc.newBlockingStub(c).listar(ListarRequest.getDefaultInstance()).getServicosList())System.out.println(s.getNome()+" -> "+s.getEndereco());}finally{Util.pararCanal(c);}
    }
    private static String euros(long c){return String.format(java.util.Locale.US,"%.2f EUR",c/100.0);}
    private static void exigir(String[] a,int n,String uso){if(a.length<n)throw new IllegalArgumentException("Uso: Cliente "+uso);}
    private static void ajuda(){
        System.out.println("Cliente <comando> <endereco_registo> <argumentos...>");
        System.out.println("  servicos <registo> | criar-conta <registo> <utilizador> <saldo_centimos>");
        System.out.println("  carregar <registo> <utilizador> <valor_centimos> <operacao_id> | saldo <registo> <utilizador>");
        System.out.println("  ementa <registo> <cantina> <AAAA-MM-DD> <refeicao> <preco_centimos>");
        System.out.println("  capacidade <registo> <cantina> <AAAA-MM-DD> <refeicao> <lugares>");
        System.out.println("  marcar <registo> <pedido_id> <utilizador> <cantina> <AAAA-MM-DD> <refeicao> [espera_segundos]");
        System.out.println("  cancelar <registo> <marcacao_id> | listar <registo> <cantina> <AAAA-MM-DD> <refeicao>");
        System.out.println("Valores monetarios em centimos (450 = 4,50 EUR).");
    }
}