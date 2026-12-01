/*
 * Controles de leitura para os diagramas Mermaid: zoom e tela cheia.
 *
 * O tema Material renderiza cada diagrama dentro de um shadow root fechado,
 * substituindo o <pre class="mermaid"> original por um <div class="mermaid">.
 * O SVG interno é, portanto, inacessível a partir do documento: a ampliação é
 * aplicada ao elemento hospedeiro, e não ao SVG.
 */
(function () {
  "use strict";

  var PASSO = 0.25;
  var MIN = 0.2;
  var MAX = 4;

  function botao(rotulo, titulo, acao) {
    var b = document.createElement("button");
    b.type = "button";
    b.className = "diagrama__botao";
    b.textContent = rotulo;
    b.title = titulo;
    b.setAttribute("aria-label", titulo);
    b.dataset.acao = acao;
    return b;
  }

  function preparar(host) {
    var moldura = document.createElement("div");
    moldura.className = "diagrama";

    var barra = document.createElement("div");
    barra.className = "diagrama__barra";

    var nivel = document.createElement("span");
    nivel.className = "diagrama__nivel";

    barra.appendChild(botao("−", "Reduzir", "reduzir"));
    barra.appendChild(nivel);
    barra.appendChild(botao("+", "Ampliar", "ampliar"));
    barra.appendChild(botao("↺", "Restaurar tamanho", "restaurar"));
    barra.appendChild(botao("⛶", "Tela cheia", "tela"));

    var area = document.createElement("div");
    area.className = "diagrama__area";

    // O palco reserva o espaço ocupado pelo diagrama ampliado, já que a
    // transformação de escala não altera o fluxo do documento.
    var palco = document.createElement("div");
    palco.className = "diagrama__palco";

    host.parentNode.insertBefore(moldura, host);
    palco.appendChild(host);
    area.appendChild(palco);
    moldura.appendChild(barra);
    moldura.appendChild(area);

    var escala = 1;
    var natural = { largura: 0, altura: 0 };

    // O SVG vive num shadow root fechado e pode ser mais largo que o <div> que o
    // hospeda, sem esticá-lo. Medir só o hospedeiro subdimensiona a moldura e o
    // desenho vaza. A extensão real vem do scroll da área, que enxerga o excesso.
    function medir() {
      host.style.transform = "none";
      host.style.width = "";
      palco.style.width = "";
      palco.style.height = "";
      var caixa = host.getBoundingClientRect();
      natural.largura = Math.max(caixa.width, area.scrollWidth);
      natural.altura = Math.max(caixa.height, area.scrollHeight);
      // Fixar a largura do hospedeiro evita que o SVG seja centralizado e tenha o
      // lado esquerdo cortado quando transborda.
      host.style.width = natural.largura + "px";
    }

    function aplicar(valor) {
      escala = Math.min(MAX, Math.max(MIN, valor));
      host.style.transformOrigin = "top left";
      host.style.transform = "scale(" + escala + ")";
      palco.style.width = natural.largura * escala + "px";
      palco.style.height = natural.altura * escala + "px";
      nivel.textContent = Math.round(escala * 100) + "%";
    }

    // Escala que faz o diagrama inteiro caber na moldura, para que a primeira
    // visualização não exija rolagem. Nunca amplia além do tamanho natural.
    function escalaDeAjuste() {
      var estilo = getComputedStyle(area);
      var largura = area.clientWidth
        - parseFloat(estilo.paddingLeft) - parseFloat(estilo.paddingRight);
      var altura = area.clientHeight
        - parseFloat(estilo.paddingTop) - parseFloat(estilo.paddingBottom);
      if (!natural.largura || !natural.altura || largura <= 0 || altura <= 0) return 1;
      return Math.min(1, largura / natural.largura, altura / natural.altura);
    }

    function reenquadrar() {
      medir();
      aplicar(escalaDeAjuste());
    }

    barra.addEventListener("click", function (evento) {
      var alvo = evento.target.closest(".diagrama__botao");
      if (!alvo) return;
      var acao = alvo.dataset.acao;
      if (acao === "ampliar") aplicar(escala + PASSO);
      else if (acao === "reduzir") aplicar(escala - PASSO);
      else if (acao === "restaurar") reenquadrar();
      else if (acao === "tela") {
        if (document.fullscreenElement === moldura) document.exitFullscreen();
        else if (moldura.requestFullscreen) moldura.requestFullscreen();
      }
    });

    // A largura disponível muda ao entrar e ao sair da tela cheia, então o
    // tamanho natural precisa ser medido outra vez.
    moldura.addEventListener("fullscreenchange", function () {
      var cheia = document.fullscreenElement === moldura;
      moldura.classList.toggle("diagrama--cheia", cheia);
      reenquadrar();
    });

    reenquadrar();

    // Uma mudança de largura da janela altera a escala de ajuste. Só reenquadra
    // enquanto a pessoa não tiver escolhido um zoom próprio.
    var ajustado = true;
    barra.addEventListener("click", function (evento) {
      if (evento.target.closest('[data-acao="ampliar"], [data-acao="reduzir"]')) ajustado = false;
      else if (evento.target.closest('[data-acao="restaurar"]')) ajustado = true;
    });
    var pendente;
    window.addEventListener("resize", function () {
      if (!ajustado) return;
      clearTimeout(pendente);
      pendente = setTimeout(reenquadrar, 150);
    });
  }

  function varrer() {
    document.querySelectorAll("div.mermaid").forEach(function (bloco) {
      if (bloco.dataset.zoom) return;
      bloco.dataset.zoom = "1";
      preparar(bloco);
    });
  }

  function iniciar() {
    varrer();

    // O Material remove a classe "mermaid" do <pre> assim que monta o bloco e
    // só a devolve, num <div> novo, quando a renderização termina. Não há como
    // saber de antemão quantos diagramas existem, então a página é observada
    // por um intervalo até que os hospedeiros apareçam.
    var observador = new MutationObserver(function (registros) {
      for (var i = 0; i < registros.length; i++) {
        var incluidos = registros[i].addedNodes;
        for (var j = 0; j < incluidos.length; j++) {
          var no = incluidos[j];
          if (no.nodeType !== 1) continue;
          if (no.matches("div.mermaid") || no.querySelector("div.mermaid")) {
            varrer();
            return;
          }
        }
      }
    });
    observador.observe(document.body, { childList: true, subtree: true });
    setTimeout(function () { observador.disconnect(); }, 30000);
  }

  if (typeof document$ !== "undefined") document$.subscribe(iniciar);
  else document.addEventListener("DOMContentLoaded", iniciar);
})();
