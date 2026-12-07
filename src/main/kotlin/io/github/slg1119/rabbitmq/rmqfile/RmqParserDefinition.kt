package io.github.slg1119.rabbitmq.rmqfile

import com.intellij.extapi.psi.PsiFileBase
import com.intellij.lang.ASTNode
import com.intellij.lang.ParserDefinition
import com.intellij.lang.PsiParser
import com.intellij.openapi.project.Project
import com.intellij.psi.FileViewProvider
import com.intellij.psi.TokenType
import com.intellij.psi.tree.IFileElementType
import com.intellij.psi.tree.TokenSet
import com.intellij.extapi.psi.ASTWrapperPsiElement

class RmqParserDefinition : ParserDefinition {
    override fun createLexer(project: Project?) = RmqLexer()
    override fun createParser(project: Project?) = PsiParser { root, builder ->
        val marker = builder.mark()
        while (!builder.eof()) builder.advanceLexer()
        marker.done(root)
        builder.treeBuilt
    }
    override fun getFileNodeType() = FILE
    override fun getWhitespaceTokens() = TokenSet.create(TokenType.WHITE_SPACE)
    override fun getCommentTokens() = TokenSet.create(RmqTokens.COMMENT, RmqTokens.TITLE)
    override fun getStringLiteralElements() = TokenSet.EMPTY
    override fun createElement(node: ASTNode) = ASTWrapperPsiElement(node)
    override fun createFile(viewProvider: FileViewProvider) = RmqPsiFile(viewProvider)

    companion object {
        private val FILE = IFileElementType(RmqLanguage)
    }
}

class RmqPsiFile(viewProvider: FileViewProvider) : PsiFileBase(viewProvider, RmqLanguage) {
    override fun getFileType() = RmqFileType.INSTANCE
}
