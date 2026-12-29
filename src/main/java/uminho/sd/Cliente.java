package uminho.sd;

import io.grpc.ManagedChannel;
import io.grpc.stub.StreamObserver;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/** Cliente de linha de comandos. O endereco do registo esta definido em Util. */
public class Cliente {
    public static void main(String[] args) {
        if(args.length<1){ajuda();return;}
        String comando=args[0].toLowerCase();
        String[] a=new String[args.length+1];
        a[0]=comando;
        a[1]=Util.REGISTO_POR_OMISSAO;
        if(args.length>1)System.arraycopy(args,1,a,2,args.length-1);
        String registo=Util.REGISTO_POR_OMISSAO;
        try{
            switch(comando){
                case "servicos" -> servicos(registo);
                case "criar-conta" -> criarConta(registo,a);
                case "carregar" -> carregar(registo,a);
                case "saldo" -> saldo(registo,a);
                case "ementa" -> ementa(registo,a);
                case "ementas" -> ementas(registo,a);
                case "cantinas" -> cantinas(registo);
                case "capacidade" -> capacidade(registo,a);
                case "marcar" -> marcar(registo,a);
                case "subscrever" -> subscrever(registo,a);
                case "cancelar" -> cancelar(registo,a);
                case "listar" -> listar(registo,a);
                default -> ajuda();
            }
        }catch(Exception e){System.err.println("Erro: "+Util.mensagemErro(e));}
    }
    private static void criarConta(String reg,String[] a){
        exigir(a,4,"criar-conta <utilizador> <saldo_centimos>");
        ManagedChannel c=Util.canal(Util.resolver(reg,"contas"));
        try{ContaReply r=ContasGrpc.newBlockingStub(c).criarConta(CriarContaRequest.newBuilder().setUtilizador(a[2]).setSaldoInicialCentimos(Long.parseLong(a[3])).build());
            System.out.println(r.getMensagem()+" | saldo="+euros(r.getSaldoCentimos()));}finally{Util.pararCanal(c);}
    }
    private static void carregar(String reg,String[] a){
        exigir(a,5,"carregar <utilizador> <valor_centimos> <operacao_id>");
        ManagedChannel c=Util.canal(Util.resolver(reg,"contas"));
        try{ContaReply r=ContasGrpc.newBlockingStub(c).carregar(MovimentoRequest.newBuilder().setUtilizador(a[2]).setValorCentimos(Long.parseLong(a[3])).setOperacaoId(a[4]).build());
            System.out.println(r.getMensagem()+" | saldo="+euros(r.getSaldoCentimos()));}finally{Util.pararCanal(c);}
    }
    private static void saldo(String reg,String[] a){
        exigir(a,3,"saldo <utilizador>");ManagedChannel c=Util.canal(Util.resolver(reg,"contas"));
        try{ConsultarSaldoReply r=ContasGrpc.newBlockingStub(c).consultarSaldo(ConsultarSaldoRequest.newBuilder().setUtilizador(a[2]).build());
            System.out.println(r.getEncontrada()?"Saldo: "+euros(r.getSaldoCentimos()):"Conta inexistente");}finally{Util.pararCanal(c);}
    }
    private static void ementa(String reg,String[] a){
        exigir(a,9,"ementa <cantina> <AAAA-MM-DD> <almoco|jantar> <prato_id> <prato> <preco_centimos> <capacidade>");
        long preco=Long.parseLong(a[7]);
        int lugares=Integer.parseInt(a[8]);
        if(preco<0)throw new IllegalArgumentException("O preco nao pode ser negativo.");
        if(lugares<=0)throw new IllegalArgumentException("A capacidade tem de ser superior a zero.");

        ManagedChannel canalEmentas=Util.canal(Util.resolver(reg,"ementas"));
        try{
            OperacaoReply r=EmentasGrpc.newBlockingStub(canalEmentas).adicionarRefeicao(RefeicaoRequest.newBuilder()
                .setCantina(a[2]).setDia(a[3]).setRefeicao(a[4]).setPratoId(a[5]).setPrato(a[6])
                .setPrecoCentimos(preco).build());
            if(!r.getSucesso()){
                System.out.println("Nao foi possivel adicionar a ementa: "+r.getMensagem());
                return;
            }
            System.out.println(r.getMensagem());
        }finally{Util.pararCanal(canalEmentas);}

        ManagedChannel canalMarcacoes=Util.canal(Util.resolver(reg,"marcacoes"));
        try{
            OperacaoMarcacaoReply capacidade=MarcacoesGrpc.newBlockingStub(canalMarcacoes)
                .definirCapacidade(CapacidadeRequest.newBuilder().setCantina(a[2]).setDia(a[3])
                    .setRefeicao(a[4]).setPratoId(a[5]).setCapacidade(lugares).build());
            if(capacidade.getSucesso()){
                System.out.println("Capacidade configurada: "+lugares+" lugares.");
            }else{
                System.out.println("AVISO: a ementa foi criada, mas nao foi possivel configurar a capacidade: "
                    +capacidade.getMensagem());
            }
        }finally{Util.pararCanal(canalMarcacoes);}
    }
    private static void ementas(String reg,String[] a){
        exigir(a,4,"ementas <cantina> <AAAA-MM-DD>");
        ManagedChannel c=Util.canal(Util.resolver(reg,"ementas"));
        try{
            ListarRefeicoesReply r=EmentasGrpc.newBlockingStub(c).listarRefeicoes(
                ListarRefeicoesRequest.newBuilder().setCantina(a[2]).setDia(a[3]).build());
            if(r.getRefeicoesCount()==0){
                System.out.println("Nao existem refeicoes registadas para essa cantina e dia.");
                return;
            }
            System.out.println("Ementa de "+a[2]+" em "+a[3]+":");
            for(ConsultarRefeicaoReply f:r.getRefeicoesList()){
                System.out.println(f.getRefeicao()+" | id="+f.getPratoId()+" | "+f.getPrato()+" | "+euros(f.getPrecoCentimos()));
            }
        }finally{Util.pararCanal(c);}
    }
    private static void cantinas(String reg){ ManagedChannel c=Util.canal(Util.resolver(reg,"ementas")); try { ListarRefeicoesReply r=EmentasGrpc.newBlockingStub(c).listarRefeicoes(ListarRefeicoesRequest.getDefaultInstance()); java.util.Set<String> n=new java.util.TreeSet<>(String.CASE_INSENSITIVE_ORDER); for(ConsultarRefeicaoReply f:r.getRefeicoesList())n.add(f.getCantina()); if(n.isEmpty())System.out.println("Ainda nao existem cantinas."); else n.forEach(System.out::println); } finally { Util.pararCanal(c); } }
    private static void capacidade(String reg,String[] a){
        exigir(a,7,"capacidade <cantina> <AAAA-MM-DD> <refeicao> <prato_id> <lugares>");ManagedChannel c=Util.canal(Util.resolver(reg,"marcacoes"));
        try{OperacaoMarcacaoReply r=MarcacoesGrpc.newBlockingStub(c).definirCapacidade(CapacidadeRequest.newBuilder().setCantina(a[2]).setDia(a[3]).setRefeicao(a[4]).setPratoId(a[5]).setCapacidade(Integer.parseInt(a[6])).build());System.out.println(r.getMensagem());}finally{Util.pararCanal(c);}
    }
    private static void marcar(String reg,String[] a){
        exigir(a,8,"marcar <pedido_id> <utilizador> <cantina> <AAAA-MM-DD> <refeicao> <prato_id>");
        int espera=0;ManagedChannel c=Util.canal(Util.resolver(reg,"marcacoes"));
        try{MarcarReply r=MarcacoesGrpc.newBlockingStub(c).withDeadlineAfter(Math.max(10,espera+8),TimeUnit.SECONDS)
            .marcar(MarcarRequest.newBuilder().setPedidoId(a[2]).setUtilizador(a[3]).setCantina(a[4]).setDia(a[5]).setRefeicao(a[6]).setPratoId(a[7]).setEsperaSegundos(espera).build());
            System.out.println((r.getSucesso()?"SUCESSO":"NAO CONCLUIDA")+" | "+r.getMensagem()+" | id="+r.getMarcacaoId()+" | estado="+r.getEstado());}finally{Util.pararCanal(c);}
    }
    private static void subscrever(String reg,String[] a) throws InterruptedException {
        exigir(a,8,"subscrever <pedido_id> <utilizador> <cantina> <AAAA-MM-DD> <refeicao> <prato_id> [prazo_segundos]");
        ManagedChannel c=Util.canal(Util.resolver(reg,"marcacoes"));
        CountDownLatch fim=new CountDownLatch(1);
        int prazo=a.length>8?Integer.parseInt(a[8]):60;
        if(prazo<=0)throw new IllegalArgumentException("O prazo da subscricao tem de ser positivo.");
        SubscreverRequest pedido=SubscreverRequest.newBuilder()
            .setPedidoId(a[2]).setUtilizador(a[3]).setCantina(a[4]).setDia(a[5]).setRefeicao(a[6])
            .setPratoId(a[7]).setPrazoSegundos(prazo).build();
        MarcacoesGrpc.newStub(c).subscrever(pedido,new StreamObserver<EventoSubscricao>() {
            @Override public void onNext(EventoSubscricao e) {
                System.out.println("Evento "+e.getSequencia()+" | "+e.getTipo()
                    +" | pedido="+e.getPedidoId()
                    +" | ordem="+e.getOrdemChegada()
                    +" | estado="+e.getEstado()
                    +" | "+e.getMensagem());
                if(!e.getMarcacaoId().isBlank())System.out.println("Marcacao: "+e.getMarcacaoId()
                    +" | preco="+euros(e.getPrecoCentimos()));
            }
            @Override public void onError(Throwable t) {
                System.err.println("Subscricao terminou com erro: "+Util.mensagemErro(t));
                fim.countDown();
            }
            @Override public void onCompleted() {
                System.out.println("Subscricao concluida.");
                fim.countDown();
            }
        });
        System.out.println("Subscricao enviada. Prazo maximo: "+prazo+" segundos. Termina quando receber uma atribuicao, erro ou expiracao.");
        try { fim.await(); }
        finally { Util.pararCanal(c); }
    }

    private static void cancelar(String reg,String[] a){
        exigir(a,3,"cancelar <marcacao_id>");ManagedChannel c=Util.canal(Util.resolver(reg,"marcacoes"));
        try{OperacaoMarcacaoReply r=MarcacoesGrpc.newBlockingStub(c).cancelar(CancelarRequest.newBuilder().setMarcacaoId(a[2]).setPedidoId("cancelar:"+a[2]).build());System.out.println(r.getMensagem());}finally{Util.pararCanal(c);}
    }
    private static void listar(String reg,String[] a){
        exigir(a,5,"listar <cantina> <AAAA-MM-DD> <refeicao> [prato_id]");
        ManagedChannel c=Util.canal(Util.resolver(reg,"marcacoes"));
        try{
            ListarMarcacoesRequest.Builder pedido=ListarMarcacoesRequest.newBuilder()
                .setCantina(a[2]).setDia(a[3]).setRefeicao(a[4]);
            if(a.length>5)pedido.setPratoId(a[5]);
            ListarMarcacoesReply r=MarcacoesGrpc.newBlockingStub(c).listar(pedido.build());

            if(r.getResumoPratosCount()>0){
                System.out.println("Resumo de marcacoes - "+a[2]+" | "+a[3]+" | "+a[4]);
                int total=0;
                for(ResumoPrato p:r.getResumoPratosList()){
                    System.out.println();\n                    System.out.println("Prato "+p.getPratoId()+" - "+p.getPrato());
                    System.out.println("Capacidade: "+p.getCapacidade());
                    System.out.println("Lugares ocupados: "+p.getOcupados()+"/"+p.getCapacidade());
                    System.out.println("Marcacoes confirmadas: "+p.getConfirmadas());
                    total+=p.getConfirmadas();
                }
                System.out.println();\n                System.out.println("Total de marcacoes confirmadas: "+total);
            }else if(a.length<=5){
                System.out.println("Nao existem pratos registados para essa refeicao.");
            }else{
                System.out.println("Capacidade: "+r.getCapacidade()+" | lugares ocupados: "+r.getOcupados());
            }
            if(r.getMarcacoesCount()>0){
                System.out.println();\n                System.out.println("Detalhe das marcacoes:");
                for(MarcacaoInfo m:r.getMarcacoesList())
                    System.out.println(m.getMarcacaoId()+" | "+m.getUtilizador()+" | "+m.getPratoId()
                        +" - "+m.getPrato()+" | "+m.getEstado()+" | "+euros(m.getPrecoCentimos()));
            }else System.out.println("Ainda nao existem marcacoes.");
        }finally{Util.pararCanal(c);}
    }
    private static void servicos(String reg){
        ManagedChannel c=Util.canal(reg);try{for(ServicoInfo s:RegistoGrpc.newBlockingStub(c).listar(ListarRequest.getDefaultInstance()).getServicosList())System.out.println(s.getNome()+" -> "+s.getEndereco());}finally{Util.pararCanal(c);}
    }
    private static String euros(long c){return String.format(java.util.Locale.US,"%.2f EUR",c/100.0);}
    private static void exigir(String[] a,int n,String uso){if(a.length<n)throw new IllegalArgumentException("Uso: Cliente "+uso);}
    private static void ajuda(){
        System.out.println("Cliente <comando> <argumentos...> (registo: "+Util.REGISTO_POR_OMISSAO+")");
        System.out.println("  servicos | cantinas | criar-conta <utilizador> <saldo_centimos>");
        System.out.println("  carregar <utilizador> <valor_centimos> <operacao_id> | saldo <utilizador>");
        System.out.println("  ementa <cantina> <AAAA-MM-DD> <almoco|jantar> <prato_id> <prato> <preco_centimos> <capacidade>");
        System.out.println("  ementas <cantina> <AAAA-MM-DD>");
        System.out.println("  capacidade <cantina> <AAAA-MM-DD> <refeicao> <prato_id> <lugares>");
        System.out.println("  marcar <pedido_id> <utilizador> <cantina> <AAAA-MM-DD> <refeicao> <prato_id>");
        System.out.println("  subscrever <pedido_id> <utilizador> <cantina> <AAAA-MM-DD> <refeicao> <prato_id> [prazo_segundos]");
        System.out.println("  cancelar <marcacao_id> | listar <cantina> <AAAA-MM-DD> <refeicao> [prato_id]");
        System.out.println("Valores monetarios em centimos (450 = 4,50 EUR).");
    }
}